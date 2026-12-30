//! Facts owned by Third-Party Harnesses, separate from the runner's shared vocabulary.
use cortexkit_causes::{Cause, Group, Value as Fact};
use serde_json::Value;

const EMIT_HEALTH_CAUSES: bool = true;
const EMIT_PROGRAM_CAUSES: bool = true;

/// A test that reads an older wire format passes its override to the tasks it starts.
#[cfg(test)]
pub(crate) fn inherit_for_test<F: std::future::Future>(
    work: F,
) -> impl std::future::Future<Output = F::Output> {
    let legacy = crate::runner::causes::disabled_for_test();
    async move {
        if legacy {
            crate::runner::causes::without_causes_for_test(work).await
        } else {
            work.await
        }
    }
}

pub(crate) fn health_enabled() -> bool {
    EMIT_HEALTH_CAUSES && !crate::runner::causes::disabled_for_test()
}

pub(crate) fn program_enabled() -> bool {
    EMIT_PROGRAM_CAUSES && !crate::runner::causes::disabled_for_test()
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Thing(pub(crate) &'static str);

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Time(pub(crate) u64);

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum SettingEffect {
    NotStarted,
    Defaults,
    PartLeftOut,
}

trait CauseValue {
    fn fact(self) -> Option<Fact>;
    #[cfg(test)]
    fn example() -> Self;
}

macro_rules! fact_value {
    ($ty:ty, $value:ident => $fact:expr, $example:expr) => {
        impl CauseValue for $ty {
            fn fact(self) -> Option<Fact> {
                let $value = self;
                Some($fact)
            }
            #[cfg(test)]
            fn example() -> Self {
                $example
            }
        }
    };
}

fact_value!(Thing, id => Fact::thing(id.0), Thing("pi"));
fact_value!(String, name => Fact::name(name), "sample name".into());
fact_value!(u64, count => Fact::count(count), 3);
fact_value!(Time, time => Fact::time(time.0), Time(1_700_000_000_000));
fact_value!(SettingEffect, effect => Fact::choice(match effect {
    SettingEffect::NotStarted => "not_started",
    SettingEffect::Defaults => "defaults",
    SettingEffect::PartLeftOut => "part_left_out",
}), SettingEffect::NotStarted);

impl<T: CauseValue> CauseValue for Option<T> {
    fn fact(self) -> Option<Fact> {
        self.and_then(CauseValue::fact)
    }
    #[cfg(test)]
    fn example() -> Self {
        Some(T::example())
    }
}

macro_rules! harness_causes {
    ($( $variant:ident $({ $($field:ident : $ty:ty),+ $(,)? })? => ($code:literal, $group:ident); )*) => {
        #[derive(Clone, Debug, PartialEq, Eq)]
        pub(crate) enum HarnessCause {
            $( $variant $({ $($field: $ty),+ })?, )*
            /// The database is damaged. The storage library publishes this cause for every
            /// module, so it isn't in this module's own list.
            DatabaseDamaged,
        }

        impl HarnessCause {
            pub(crate) fn entry(self) -> Cause {
                match self {
                    $( Self::$variant $({ $($field),+ })? => {
                        let cause = Cause::new($code, Group::$group).with_module("thalamus-harness");
                        $($(let cause = if let Some(value) = $field.fact() {
                            cause.with_value(stringify!($field), value)
                        } else { cause };)+)?
                        cause
                    }, )*
                    Self::DatabaseDamaged => {
                        cortexkit_store::StoreError::Damaged(String::new()).cause("thalamus-harness")
                    }
                }
            }

            #[cfg(test)]
            fn examples() -> Vec<Self> {
                vec![$(Self::$variant $({ $($field: <$ty>::example()),+ })?),*]
            }
        }
    };
}

harness_causes! {
    SettingUnusable { setting: Option<String>, effect: SettingEffect } => ("setting_unusable", SETTINGS);
    SettingsNotApproved => ("settings_not_approved", SETTINGS);
    VaultNotAnswering => ("vault_not_answering", VAULT_LOCKED);
    DataFromMuchOlder => ("data_from_much_older", UPDATE);
    OlderProgramsRunning => ("older_programs_running", WAIT);
    FolderClosed { folder: String } => ("folder_closed", DISK);
    RestoreUnfinished => ("restore_unfinished", OTHER);
    DataNotOpen => ("data_not_open", WAIT);
    StartUnclear => ("start_unclear", OTHER);
    StartFailed => ("start_failed", DEFECT);
    ServiceNotConnected => ("service_not_connected", CONNECTION);
    ServiceTooOld => ("service_too_old", UPDATE);
    BusNotReachable => ("bus_not_reachable", CONNECTION);
    ProgramNotReady { program: Option<Thing> } => ("program_not_ready", WAIT);
    ProgramSilent { program: Option<Thing>, chats: u64 } => ("program_silent", OTHER);
    EventsNotKept => ("events_not_kept", DEFECT);
    CleanupWaits { program: Option<Thing> } => ("cleanup_waits", WAIT);
    UsageRecordsClosed { program: Option<Thing> } => ("usage_records_closed", DISK);
    UsageReportsWait => ("usage_reports_wait", WAIT);
    RestoredChatsUnread { chats: Option<u64> } => ("restored_chats_unread", DISK);
    MovedChatsDiffer { chats: Option<u64> } => ("moved_chats_differ", DEFECT);
    LoginPartFailed { program: Thing, provider: Option<Thing> } => ("login_part_failed", SIGN_IN);
    ExtensionNotLoaded { program: Option<Thing> } => ("extension_not_loaded", DEFECT);
    StepsRefused { chats: Option<u64> } => ("steps_refused", OTHER);
    ProgramMissing { program: Thing } => ("program_missing", NOT_FOUND);
    PiFromNpmNeeded => ("pi_from_npm_needed", NOT_FOUND);
    ProgramTooOld { program: Thing, version: Option<String>, needed: Option<String> } => ("program_too_old", UPDATE);
    ProgramHasFault { program: Thing, version: String } => ("program_has_fault", UPDATE);
    ProgramDoesNotStart { program: Thing } => ("program_does_not_start", OTHER);
    ProgramIncomplete { program: Thing } => ("program_incomplete", NOT_FOUND);
    ProgramSwitchedOff { program: Thing } => ("program_switched_off", SETTINGS);
    ProgramNotForSystem { program: Thing } => ("program_not_for_system", NOT_FOUND);
    ProgramNotOffered { program: Thing } => ("program_not_offered", NOT_FOUND);
    CompanyForbids { program: Thing, rule: Option<String> } => ("company_forbids", PERMISSION);
    DownloadFailed { program: Thing } => ("download_failed", CONNECTION);
    DownloadDamaged { program: Thing } => ("download_damaged", CONNECTION);
    InstallTookTooLong { program: Thing } => ("install_took_too_long", WAIT);
    InstallAlreadyRunning { program: Thing } => ("install_already_running", WAIT);
    InstallFolderUnsafe { folder: String } => ("install_folder_unsafe", PERMISSION);
    InstallRecordsDamaged => ("install_records_damaged", DISK);
    ProgramInUse { program: Thing } => ("program_in_use", WAIT);
    VersionListOld { since: Time } => ("version_list_old", CONNECTION);
    VersionListMissing => ("version_list_missing", CONNECTION);
    VersionListDamaged => ("version_list_damaged", DEFECT);
    ClockWrong { shown: Time } => ("clock_wrong", SETTINGS);
    NewerCortexkitNeeded { program: Option<Thing> } => ("newer_cortexkit_needed", UPDATE);
}

impl HarnessCause {
    pub(crate) fn list(self) -> Option<Value> {
        let entry = self.entry();
        entry.check().ok()?;
        Some(Value::Array(vec![entry.to_json_value()]))
    }
}

#[cfg(test)]
#[test]
fn harness_causes_fit_the_published_list() {
    let list: cortexkit_causes::CauseList =
        serde_json::from_str(include_str!("../causes/thalamus-harness.json")).unwrap();
    list.check().unwrap();
    let other_setting_effects =
        [SettingEffect::Defaults, SettingEffect::PartLeftOut].map(|effect| {
            HarnessCause::SettingUnusable {
                setting: None,
                effect,
            }
        });
    for cause in HarnessCause::examples()
        .into_iter()
        .chain(other_setting_effects)
    {
        let entry = cause.entry();
        assert_eq!(entry.module.as_deref(), Some("thalamus-harness"));
        entry.check().unwrap();
        list.allows(&entry)
            .unwrap_or_else(|error| panic!("{}: {error}", entry.code));
    }
}
