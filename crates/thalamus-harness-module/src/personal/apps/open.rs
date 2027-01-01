use super::*;

const OPEN_WAIT: Duration = Duration::from_secs(30);

struct Opening {
    attached: Attached,
    request: Open,
    file: Option<PathBuf>,
    ancestors: Vec<String>,
    temporary: bool,
    require_open: bool,
}

#[derive(Default)]
struct PendingScopes {
    before: BTreeMap<String, Option<Scope>>,
    upsert: Vec<Scope>,
}

impl PendingScopes {
    fn read(&mut self, apps: &Apps, session: &str) -> Result<Option<Scope>, Refusal> {
        let scope = apps.scope(session)?;
        self.before.insert(session.into(), scope.clone());
        Ok(scope)
    }

    fn check(&self, apps: &Apps) -> Result<(), Refusal> {
        for (session, scope) in &self.before {
            if apps.scope(session)?.as_ref() != scope.as_ref() {
                return Err(scopes::unavailable());
            }
        }
        Ok(())
    }

    async fn publish(&self, owner: &mut Owner) -> Result<u64, Refusal> {
        if !self.upsert.is_empty() {
            owner.apply(&self.upsert, &[]).await?;
        }
        Ok(owner.version())
    }

    async fn abandon(&self, owner: &mut Owner, apps: &Apps, version: u64) {
        if self.upsert.is_empty() {
            return;
        }
        if self.check(apps).is_err() {
            owner.needs_sync();
        } else if owner.holds(version) {
            let (mut restore, mut end) = (Vec::new(), Vec::new());
            for scope in &self.upsert {
                match &self.before[&scope.session] {
                    Some(before) => restore.push(before.clone()),
                    None => end.push(scope.clone()),
                }
            }
            end.reverse();
            let _ = owner.apply(&restore, &end).await;
        }
        owner.retry_sync(&apps.db).await;
    }
}

impl Apps {
    pub(super) async fn open(
        self: &Arc<Self>,
        route: &Arc<AppRoute>,
        connection: Option<&Arc<scopes::Connection>>,
        managed: &Runner,
        request: Open,
        require_open: bool,
    ) -> Result<Value, Refusal> {
        let native = &request.session_id;
        if !admission::valid_id(native) {
            return Err(admission::missing());
        }
        let attached = route
            .state
            .lock()
            .await
            .attached
            .clone()
            .expect("admitted app");
        let profile = &attached.profile;
        let session = session(profile, native);
        admission::check_managed(managed, profile.app, native)?;
        {
            let _chat = tokio::time::timeout(OPEN_WAIT, self.chat_locks.lock(&session))
                .await
                .map_err(|_| scopes::unavailable())?;
            if let Some(answer) = self
                .cached_open(route, profile, native, &session, require_open)
                .await?
            {
                return Ok(answer);
            }
        }

        profiles::app_store(&self.root, profile.app, &profile.store_path, false)
            .map_err(|_| admission::unsupported())?;
        let connection = connection.cloned().ok_or_else(scopes::unavailable)?;
        let (file, ancestors, temporary) = match profile.app {
            App::Opencode2 => (
                None,
                admission::opencode_parents(profile, &request, managed)?,
                false,
            ),
            App::Pi => {
                let file = admission::pi_file(profile, &request)?;
                let temporary = file.is_none();
                (file, Vec::new(), temporary)
            }
        };
        let opening = Opening {
            attached,
            request,
            file,
            ancestors,
            temporary,
            require_open,
        };
        let (apps, route) = (self.clone(), route.clone());
        // Even if the request is cancelled, finish or end any scopes we publish to the service.
        tokio::spawn(async move { apps.admit_opening(&route, connection, opening).await })
            .await
            .map_err(|_| scopes::unavailable())?
    }

    async fn cached_open(
        &self,
        route: &AppRoute,
        profile: &Profile,
        native: &str,
        session: &str,
        require_open: bool,
    ) -> Result<Option<Value>, Refusal> {
        let state = route.state.lock().await;
        if !route.live() {
            return Err(scopes::unavailable());
        }
        let Some(opened) = state.opened.get(native) else {
            return if require_open {
                Err(admission::missing())
            } else {
                Ok(None)
            };
        };
        let (epoch, answer) = (opened.scope_epoch, opened.answer.clone());
        drop(state);
        let Some(scope) = self.scope(session)?.filter(|scope| scope.epoch == epoch) else {
            return Ok(None);
        };
        tasks::remember_chat(self, &profile.profile_id, &scope)?;
        self.touch(session, crate::now().0)?;
        Ok(Some(answer))
    }

    async fn admit_opening(
        &self,
        route: &Arc<AppRoute>,
        connection: Arc<scopes::Connection>,
        opening: Opening,
    ) -> Result<Value, Refusal> {
        let native = opening.request.session_id.clone();
        let profile = &opening.attached.profile;
        let harness = profile.app.harness();
        let session = session(profile, &native);
        let ancestors: Vec<_> = opening
            .ancestors
            .iter()
            .map(|id| super::session(profile, id))
            .collect();
        // A fork can create its ancestors' scopes. All openings lock that set in the same order.
        let _chats = tokio::time::timeout(OPEN_WAIT, async {
            let order: BTreeSet<_> = ancestors.iter().chain([&session]).collect();
            let mut guards = Vec::with_capacity(order.len());
            for chat in order {
                guards.push(self.chat_locks.lock(chat).await);
            }
            guards
        })
        .await
        .map_err(|_| scopes::unavailable())?;
        if let Some(answer) = self
            .cached_open(route, profile, &native, &session, opening.require_open)
            .await?
        {
            return Ok(answer);
        }

        let mut pending = PendingScopes::default();
        let existing = pending.read(self, &session)?;
        let catalog = if existing.is_none()
            || opening.request.first
            || self.runner.personal_plan_needs_catalog(harness, &session)?
        {
            tokio::time::timeout(Duration::from_secs(2), self.catalogs.catalog())
                .await
                .ok()
                .and_then(Result::ok)
                .unwrap_or(Value::Null)
        } else {
            Value::Null
        };
        let installed = installed(&catalog);
        let mut scope = if let Some(scope) = existing.clone() {
            for ancestor in &ancestors {
                pending.read(self, ancestor)?;
            }
            scope
        } else {
            let folder = admission::folder(&opening.attached.folder)?;
            let project_id = admission::project(&self.connection_file, &catalog, &folder).await?;
            let workdir = folder.to_str().ok_or_else(scopes::unavailable)?;
            let new_scope = |session: &str, parent| -> Result<_, Refusal> {
                Ok(Scope {
                    session: session.into(),
                    epoch: self.epoch()?,
                    workdir: workdir.into(),
                    project_id: project_id.clone(),
                    parent,
                    magic_context: false,
                    housekeeping: false,
                })
            };
            let mut parent = None;
            for ancestor in &ancestors {
                let scope = match pending.read(self, ancestor)? {
                    Some(scope) => scope,
                    None => {
                        let scope = new_scope(ancestor, parent)?;
                        pending.upsert.push(scope.clone());
                        scope
                    }
                };
                parent = Some(scope.parent());
            }
            new_scope(&session, parent)?
        };
        scope.magic_context |= installed.iter().any(|id| id == plan::MAGIC_CONTEXT);
        if existing.as_ref() != Some(&scope) {
            pending.upsert.push(scope.clone());
        }
        if !route.live() {
            return Err(scopes::unavailable());
        }
        let mut version = {
            let mut owner = self.owner.lock().await;
            owner.ensure_current(connection.clone(), &self.db).await?;
            pending.check(self)?;
            match pending.publish(&mut owner).await {
                Ok(version) => version,
                Err(error) => {
                    owner.retry_sync(&self.db).await;
                    return Err(error);
                }
            }
        };

        if let Some(compacts) = opening.request.compacts {
            self.person.note_opening(&session, compacts);
        }
        let setting = self
            .choices
            .guidance(&profile.profile_id, scope.project_id.as_deref());
        let chat = crate::runner::PersonalChat {
            harness,
            id: &native,
            session: &session,
            folder: &scope.workdir,
            content: content(profile, &native, opening.file.as_deref()),
            head: scope.parent.is_none(),
            scope: scope.route_scope(),
            plan: plan::items(
                &installed,
                &setting,
                !opening.temporary,
                scope.parent.is_some(),
            ),
            provider_order: &plan::order(),
            renew: opening.request.first,
        };
        let admitted = self
            .runner
            .admit_personal_chat_while(chat, || route.live())
            .await;
        let mut owner = self.owner.lock().await;
        let mut saved = false;
        let result = async {
            let admitted = admitted.map_err(|refusal| {
                tracing::warn!(target: "personal", app = harness, code = %refusal.code,
                    reason = %refusal.message, "a person's chat could not be admitted");
                scopes::unavailable()
            })?;
            if !owner.holds(version) {
                owner.ensure_current(connection, &self.db).await?;
                pending.check(self)?;
                version = pending.publish(&mut owner).await?;
            }
            let mut route_state = route.state.lock().await;
            if !route.live() || !owner.holds(version) || !admitted.is_current(&self.runner)? {
                return Err(scopes::unavailable());
            }
            pending.check(self)?;
            let now = crate::now().0;
            // A full sync must only pick up scopes whose admissions finished.
            if !pending.upsert.is_empty() {
                self.save_scopes(
                    harness,
                    &pending.upsert,
                    &scope,
                    &opening.request,
                    opening.file.as_ref(),
                    opening.temporary,
                    now,
                )?;
                saved = true;
            }
            tasks::remember_chat(self, &profile.profile_id, &scope)?;
            self.touch(&session, now)?;
            {
                let mut state = self.state.lock().await;
                let routes = state.routes.entry(session).or_default();
                let weak = Arc::downgrade(route);
                routes.retain(|route| route.strong_count() > 0);
                if !routes.iter().any(|route| route.ptr_eq(&weak)) {
                    routes.push(weak);
                }
            }
            route_state.opened.insert(
                native,
                Opened {
                    scope_epoch: scope.epoch,
                    request: opening.request,
                    answer: admitted.answer.clone(),
                },
            );
            Ok(admitted.answer)
        }
        .await;
        if result.is_err() && !saved {
            pending.abandon(&mut owner, self, version).await;
        }
        result
    }
}

fn installed(catalog: &Value) -> Vec<String> {
    catalog["modules"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|module| {
            module["capabilities"]["provides"]
                .as_array()
                .is_some_and(|tokens| {
                    tokens
                        .iter()
                        .any(|token| token == super::super::SCOPE_CAPABILITY)
                })
        })
        .filter_map(|module| module["module_id"].as_str().map(str::to_owned))
        .collect()
}
