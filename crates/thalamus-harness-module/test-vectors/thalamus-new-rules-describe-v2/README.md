# `role.describe` with decision-account enforcement

Version 2 adds `decision_accounts_only` on Claude Code and Antigravity. Their gateways
use only accounts that routing grants for the turn's decision. OpenCode 2 and
Pi do not declare this group because their sign-in plugins can choose a login.
