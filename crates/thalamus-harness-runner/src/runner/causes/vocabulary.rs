//! The common runner cause types and their entries.
use cortexkit_causes::{Cause, Group, Value as Fact};

/// A named object, as opposed to a display name with no id.
#[derive(Clone, Debug, PartialEq)]
pub struct Thing(pub String);

trait CauseValue {
    fn fact(self) -> Option<Fact>;
    #[cfg(test)]
    fn example() -> Self;
}

impl CauseValue for Thing {
    fn fact(self) -> Option<Fact> {
        Some(Fact::thing(self.0))
    }

    #[cfg(test)]
    fn example() -> Self {
        Self("synthetic-id".into())
    }
}

impl CauseValue for String {
    fn fact(self) -> Option<Fact> {
        Some(Fact::name(self))
    }

    #[cfg(test)]
    fn example() -> Self {
        "sample name".into()
    }
}

impl CauseValue for u64 {
    fn fact(self) -> Option<Fact> {
        Some(Fact::count(self))
    }

    #[cfg(test)]
    fn example() -> Self {
        3
    }
}

impl<T: CauseValue> CauseValue for Option<T> {
    fn fact(self) -> Option<Fact> {
        self.and_then(CauseValue::fact)
    }

    #[cfg(test)]
    fn example() -> Self {
        Some(T::example())
    }
}

macro_rules! choice {
    ($name:ident { $first:ident => $first_value:literal $(, $variant:ident => $value:literal)* $(,)? }) => {
        #[derive(Clone, Debug, PartialEq)]
        pub enum $name { $first, $($variant),* }

        impl CauseValue for $name {
            fn fact(self) -> Option<Fact> {
                Some(Fact::choice(match self {
                    Self::$first => $first_value,
                    $(Self::$variant => $value,)*
                }))
            }

            #[cfg(test)]
            fn example() -> Self { Self::$first }
        }
    };
}

choice!(Window { FiveHour => "five_hour", SevenDay => "seven_day", Monthly => "monthly", Other => "other" });
choice!(Content { Security => "security", Biology => "biology", Other => "other" });
choice!(FileKind { Picture => "picture", Pdf => "pdf", Sound => "sound", Video => "video", Other => "other" });

macro_rules! runner_causes {
    ($( $variant:ident $({ $($field:ident : $ty:ty),+ $(,)? })? => ($code:literal, $group:ident); )*) => {
        #[derive(Clone, Debug, PartialEq)]
        pub enum RunnerCause {
            $( $variant $({ $($field: $ty),+ })?, )*
        }

        impl RunnerCause {
            pub fn entry(self) -> Cause {
                match self {
                    $( Self::$variant $({ $($field),+ })? => {
                        let cause = Cause::new($code, Group::$group).with_module("llm-runner");
                        $($(let cause = if let Some(value) = $field.fact() {
                            cause.with_value(stringify!($field), value)
                        } else { cause };)+)?
                        cause
                    }, )*
                }
            }

            #[cfg(test)]
            pub(super) fn examples() -> Vec<Self> {
                vec![$(Self::$variant $({ $($field: <$ty>::example()),+ })?),*]
            }
        }
    };
}

runner_causes! {
    AccessEnded { provider: Option<Thing> } => ("access_ended", PROVIDER);
    AnswerTooLong { model: Option<Thing> } => ("answer_too_long", LIMIT);
    ChatAtItsCeiling => ("chat_at_its_ceiling", LIMIT);
    ChatDeleted => ("chat_deleted", NOT_FOUND);
    ChatElsewhere { place: Option<Thing> } => ("chat_elsewhere", NOT_FOUND);
    ChatMoving => ("chat_moving", WAIT);
    ChatSwitched { program: Option<Thing> } => ("chat_switched", NOT_FOUND);
    ChatTooLong { model: Option<Thing> } => ("chat_too_long", LIMIT);
    ChatWithoutFonso => ("chat_without_fonso", INPUT);
    ContentRefused { provider: Option<Thing>, about: Option<Content> } => ("content_refused", PROVIDER);
    CreditUsedUp { provider: Option<Thing> } => ("credit_used_up", LIMIT);
    CutByRestart => ("cut_by_restart", OTHER);
    FileKindNotRead { model: Option<Thing>, kind: Option<FileKind> } => ("file_kind_not_read", INPUT);
    FileTooLarge { size: Option<u64>, limit: Option<u64> } => ("file_too_large", LIMIT);
    FileUnreadable => ("file_unreadable", DISK);
    FolderMissing { folder: String } => ("folder_missing", NOT_FOUND);
    KeyRefused { provider: Option<Thing> } => ("key_refused", SIGN_IN);
    MemoryUnavailable => ("memory_unavailable", OTHER);
    MessageAlreadyStarted => ("message_already_started", INPUT);
    MessageExpired => ("message_expired", OTHER);
    MessageNotDelivered { program: Option<Thing> } => ("message_not_delivered", OTHER);
    MessageTooLong { limit: Option<u64> } => ("message_too_long", LIMIT);
    MessageUncertain => ("message_uncertain", OTHER);
    MessageWithdrawn => ("message_withdrawn", INPUT);
    ModelListChanged => ("model_list_changed", OTHER);
    ModelListWaits => ("model_list_waits", WAIT);
    ModelMissing { model: Thing, provider: Option<Thing> } => ("model_missing", NOT_FOUND);
    ModelRetired { model: Thing, provider: Option<Thing> } => ("model_retired", PROVIDER);
    NoAccountFits { provider: Option<Thing> } => ("no_account_fits", OTHER);
    NoAccountYet => ("no_account_yet", OTHER);
    NoSignIn { provider: Thing } => ("no_sign_in", SIGN_IN);
    PartNotAnswering { part: Thing } => ("part_not_answering", CONNECTION);
    PartRefused { part: Thing } => ("part_refused", OTHER);
    PlacesTaken => ("places_taken", LIMIT);
    PlanUsedUp { provider: Option<Thing>, until: Option<u64>, window: Option<Window> } => ("plan_used_up", LIMIT);
    ProgramBroken { program: Thing } => ("program_broken", OTHER);
    ProgramEnded { program: Option<Thing> } => ("program_ended", OTHER);
    ProgramNotAllowed { program: Thing } => ("program_not_allowed", PERMISSION);
    ProgramNotThere { program: Thing } => ("program_not_there", NOT_FOUND);
    ProgramOff { program: Thing } => ("program_off", SETTINGS);
    ProviderBusy { provider: Option<Thing> } => ("provider_busy", PROVIDER);
    ProviderHasAFault { provider: Option<Thing> } => ("provider_has_a_fault", PROVIDER);
    ProviderRefused { provider: Option<Thing> } => ("provider_refused", PROVIDER);
    ProviderSilent { provider: Option<Thing> } => ("provider_silent", PROVIDER);
    ProviderUnreachable { provider: Option<Thing> } => ("provider_unreachable", CONNECTION);
    RepeatsItself { tool: Option<String> } => ("repeats_itself", OTHER);
    RunnerFault => ("runner_fault", DEFECT);
    SignInEnded { provider: Option<Thing> } => ("sign_in_ended", SIGN_IN);
    SpendingApprovalPending => ("spending_approval_pending", WAIT);
    SpendingCheckAway => ("spending_check_away", WAIT);
    SpendingLimit { until: Option<u64> } => ("spending_limit", LIMIT);
    SpendingPlacementChanged => ("spending_placement_changed", INPUT);
    StepsUsedUp { limit: Option<u64> } => ("steps_used_up", LIMIT);
    StopNotFinished { chats: Option<u64> } => ("stop_not_finished", OTHER);
    StopTooOld => ("stop_too_old", OTHER);
    TimeUsedUp => ("time_used_up", LIMIT);
    TooMuchAttached { limit: Option<u64> } => ("too_much_attached", LIMIT);
    ToolUncertain { tool: Option<String> } => ("tool_uncertain", OTHER);
    WaitsForSignIn { provider: Option<Thing> } => ("waits_for_sign_in", SIGN_IN);
    WorkEnded => ("work_ended", OTHER);
}
