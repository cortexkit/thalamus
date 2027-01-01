//! What a person chose for CortexKit in their own OpenCode and Pi (`personal_apps`), by app
//! profile. Setup writes it from the settings of the plugins that CortexKit takes the place
//! of. A member that is left out has its default, and a project's member counts before its
//! profile's.
//!
//! It applies to a running module, so that a switch in Alfonso ends no chat. [`Choices`] is
//! what the module reads it from.

use std::sync::{Arc, RwLock};

use super::*;

/// By the profile id that this module gave (`personal.ensure_profile`), which belongs to one
/// app and one folder of its settings.
pub(crate) type PersonalApps = BTreeMap<String, PersonalApp>;

/// The mark that keeps Magic Context's guidance out of an agent whose own text holds it.
const SKIP_MARK: &str = "<!-- magic-context: skip -->";
/// The ids of profiles and projects.
const ID: &str = "^[A-Za-z0-9_.:-]{1,128}$";

settings_object!(PersonalApp {
    #[serde(skip_serializing_if = "Option::is_none")]
    guidance: Option<bool> = None => |_: &Option<bool>| guidance(),
    #[serde(skip_serializing_if = "Option::is_none")]
    guidance_skip_marks: Option<Vec<String>> = None => |_: &Option<Vec<String>>| skip_marks(),
    // A longer list lets more code run, so a change of it keeps its question.
    #[serde(skip_serializing_if = "Option::is_none")]
    background_extensions: Option<Vec<String>> = None => |_: &Option<Vec<String>>| optional_titled(
        lines("Pi extension."),
        "Extensions for background work",
        "Load these Pi extensions when Pi works in the background, for example one that signs you in.",
    ),
    #[serde(deserialize_with = "unique_keys", skip_serializing_if = "BTreeMap::is_empty")]
    projects: BTreeMap<String, PersonalProject> = BTreeMap::new() => |_: &BTreeMap<String, PersonalProject>| optional_titled(
        by_id(optional(PersonalProject::schema(), "Choices for one project.")),
        "Settings for single projects",
        "Choose something else for a single project, by its project ID.",
    ),
});

settings_object!(PersonalProject {
    #[serde(skip_serializing_if = "Option::is_none")]
    guidance: Option<bool> = None => |_: &Option<bool>| guidance(),
    #[serde(skip_serializing_if = "Option::is_none")]
    guidance_skip_marks: Option<Vec<String>> = None => |_: &Option<Vec<String>>| skip_marks(),
});

fn guidance() -> Value {
    ordinary(optional_titled(
        json!({"type": "boolean"}),
        "Memory guidance",
        "Tell the model how to use Magic Context's tools. On when left out.",
    ))
}

fn skip_marks() -> Value {
    ordinary(optional_titled(
        lines("Text that marks an agent."),
        "Marks that skip the memory guidance",
        "Leave the guidance out for an agent whose own text holds one of these marks.",
    ))
}

/// A change of this setting lets nothing do more.
fn ordinary(mut schema: Value) -> Value {
    schema["x-ck-guards"] = json!(false);
    schema
}

fn lines(description: &str) -> Value {
    let line = json!({"type": "string", "pattern": "^[^\\x00-\\x1f\\x7f]{1,1024}$"});
    json!({"type": "array", "uniqueItems": true, "maxItems": 64, "items": optional(line, description)})
}

fn by_id(entry: Value) -> Value {
    json!({"type": "object", "unevaluatedProperties": false, "patternProperties": {ID: entry}})
}

pub(super) fn schema() -> Value {
    let mut schema = by_id(optional(
        PersonalApp::schema(),
        "Choices for one app profile.",
    ));
    schema["default"] = json!({});
    let mut schema = titled(
        schema,
        "Your own OpenCode and Pi",
        "Choose how CortexKit works in your own OpenCode and Pi, by app profile on this computer.",
    );
    live(&mut schema);
    schema
}

/// Everything in this section applies without a new start.
fn live(node: &mut Value) {
    match node {
        Value::Object(members) => {
            if let Some(apply) = members.get_mut("x-ck-apply") {
                *apply = json!("live");
            }
            members.values_mut().for_each(live);
        }
        Value::Array(items) => items.iter_mut().for_each(live),
        _ => {}
    }
}

/// Whether Magic Context's guidance goes into the system text of a chat, and the marks that
/// keep it out of an agent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Guidance {
    pub on: bool,
    pub skip_marks: Vec<String>,
}

/// The choices that count now, shared by everybody who asks for them.
#[derive(Clone, Debug, Default)]
pub(crate) struct Choices(Arc<RwLock<PersonalApps>>);

impl Choices {
    pub(crate) fn new(apps: PersonalApps) -> Self {
        Self(Arc::new(RwLock::new(apps)))
    }

    pub(crate) fn set(&self, apps: PersonalApps) {
        *self.0.write().unwrap_or_else(|p| p.into_inner()) = apps;
    }

    /// The choice for a chat of `profile`, in `project` when its folder has one.
    pub(crate) fn guidance(&self, profile: &str, project: Option<&str>) -> Guidance {
        let apps = self.0.read().unwrap_or_else(|p| p.into_inner());
        let app = apps.get(profile);
        let project = app
            .zip(project)
            .and_then(|(app, project)| app.projects.get(project));
        let on = project.and_then(|choice| choice.guidance);
        let marks = project.and_then(|choice| choice.guidance_skip_marks.as_ref());
        Guidance {
            on: on.or_else(|| app?.guidance).unwrap_or(true),
            skip_marks: marks
                .or_else(|| app?.guidance_skip_marks.as_ref())
                .cloned()
                .unwrap_or_else(|| vec![SKIP_MARK.into()]),
        }
    }

    /// The extensions that a background run of the Pi `profile` loads.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "background work needs an open app until the module can start one"
        )
    )]
    pub(crate) fn background_extensions(&self, profile: &str) -> Vec<String> {
        let apps = self.0.read().unwrap_or_else(|p| p.into_inner());
        apps.get(profile)
            .and_then(|app| app.background_extensions.clone())
            .unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn choices(apps: Value) -> Choices {
        let settings = parse(&json!({"personal_apps": apps}).to_string()).unwrap();
        // The service delivers exactly what the person approved.
        let approved = serde_json::to_value(&settings).unwrap();
        assert_eq!(from_effective(&approved).unwrap(), settings);
        Choices::new(settings.personal_apps)
    }

    #[test]
    fn a_projects_choice_counts_before_its_profiles_and_that_before_the_default() {
        let choices = choices(json!({
            "prof-1": {"guidance": false, "projects": {
                "pj-on": {"guidance": true}, "pj-marks": {"guidance_skip_marks": []}}},
            "prof-2": {"guidance_skip_marks": ["no memory"], "background_extensions": ["npm:my-login"]},
        }));
        let of = |profile, project| {
            let Guidance { on, skip_marks } = choices.guidance(profile, project);
            (on, skip_marks)
        };
        let usual = || vec![SKIP_MARK.to_owned()];
        assert_eq!(of("prof-1", None), (false, usual()));
        assert_eq!(of("prof-1", Some("pj-on")), (true, usual()));
        assert_eq!(of("prof-1", Some("pj-marks")), (false, vec![]));
        assert_eq!(of("prof-1", Some("pj-other")), (false, usual()));
        assert_eq!(
            of("prof-2", Some("pj-on")),
            (true, vec!["no memory".into()])
        );
        assert_eq!(of("prof-3", None), (true, usual()));
        assert_eq!(choices.background_extensions("prof-2"), ["npm:my-login"]);
        assert!(choices.background_extensions("prof-1").is_empty());
    }

    #[test]
    fn an_entry_that_can_not_be_meant_is_refused_where_it_stands() {
        for (entry, at) in [
            (json!({"guidance": null}), "/personal_apps/prof-1/guidance"),
            (
                json!({"guidance_skip_marks": [""]}),
                "/personal_apps/prof-1/guidance_skip_marks/0",
            ),
            (
                json!({"guidance_skip_marks": ["two\nlines"]}),
                "/personal_apps/prof-1/guidance_skip_marks/0",
            ),
            (json!({"typo": true}), "/personal_apps/prof-1/typo"),
            (
                json!({"projects": {"pj-1": {"background_extensions": []}}}),
                "/personal_apps/prof-1/projects/pj-1/background_extensions",
            ),
        ] {
            let text = json!({"personal_apps": {"prof-1": entry}}).to_string();
            assert_eq!(parse(&text).unwrap_err().pointer, at);
        }
        assert!(parse(r#"{"personal_apps": {"../x": {}}}"#).is_err());
        assert!(parse(r#"{"personal_apps": {"prof-1": {}, "prof-1": {}}}"#).is_err());
    }

    #[test]
    fn a_view_approved_before_this_setting_existed_stays_valid() {
        let mut view = serde_json::to_value(Settings::default()).unwrap();
        view.as_object_mut().unwrap().remove("personal_apps");
        assert_eq!(from_effective(&view).unwrap(), Settings::default());
    }

    /// With Settings protection on, only a change that lets more code run asks the person.
    #[test]
    fn only_the_list_of_extensions_is_a_guarded_change() {
        let schema = review::schema();
        for (path, ordinary) in [
            ("/personal_apps/prof-1/guidance", true),
            ("/personal_apps/prof-1/guidance_skip_marks", true),
            ("/personal_apps/prof-1/projects/pj-1/guidance", true),
            ("/personal_apps/prof-1/background_extensions", false),
        ] {
            assert_eq!(schema.is_ordinary(path), ordinary, "{path}");
        }
    }
}
