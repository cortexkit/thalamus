# Third-Party Harnesses

Third-Party Harnesses lets the chats of your Fonsos and Projects run in Claude Code, Google's Antigravity, OpenCode or Pi. You write in the Alfonso app as always. CortexKit starts the program a chat needs, gives it the chat's instructions and tools, and shows its answers in the app.

## What you need

- **A Claude plan runs in Claude Code.** The program has to be on the computer where CortexKit runs.
- **An Antigravity plan runs in Antigravity.** The same goes for this program.
- **OpenCode:** CortexKit uses the OpenCode 2 you already have, or installs one for you. It has to be version 2.3.2 or later. OpenCode 1 is too old.
- **Pi:** CortexKit uses the Pi you already have. It has to be version 1.6.0 or later. CortexKit doesn't install Pi; to get it, run `npm install -g @earendil-works/pi-coding-agent`.

If you use none of these, you need nothing from this page. Chats that run in Model Runner work without these programs.

If you already have Claude Code, Antigravity or OpenCode 2, CortexKit finds your copy and uses it. If you don't, CortexKit can install one for you. Pi you install yourself.

In Antigravity chats you can send photos, ask side questions and use the `/` commands. They also take a limit on the length of a reply and tasks without tools. A side question is a quick question about a chat that isn't added to it.

## See, install and remove the programs

Run these commands in a terminal on the computer where CortexKit runs.

**See what is there:**

```sh
ck harness status
```

It prints one line for each program, for example:

```text
Claude Code 2.1.358: found on this computer
Antigravity: not installed. To install it, run `ck harness install antigravity`.
OpenCode: not installed. To install it, run `ck harness install opencode`.
```

A line can also say:

- **"not verified yet"**: CortexKit hasn't tested this version. It runs all the same. Only a version that is known not to work is refused.
- **"Version … is newer and tested"**: the line names the command that gets it.

**Install a program:**

```sh
ck harness install claude-code
ck harness install antigravity
ck harness install opencode
ck harness install pi
```

CortexKit asks you to confirm that it's you, then downloads the program and shows how far it is. Claude Code comes from npm and is about 160 MB; Antigravity comes from Google's release on GitHub and is about 100 to 130 MB. CortexKit installs only a version on a list it has signed, and throws a download away if it isn't exactly the listed file. A copy of your own that works is left as it is, and nothing is downloaded. For your own OpenCode or Pi, see [below](#use-the-opencode-or-pi-you-have).

OpenCode here runs with your sign-ins and keys, so it needs at least one of them. OpenCode's own free models, the ones that need no key, aren't offered: OpenCode's service answers them only in its own app. The free models of an OpenCode Go plan are offered as long as OpenCode has them.

CortexKit keeps the copies that it installed up to date by itself, in the background and without asking again. An answer that is running is never cut off for that: a chat takes the new version the next time its program starts, and OpenCode changes over when none of its chats is working. Copies that you installed yourself are never touched.

If you press Ctrl-C, only the command ends. The install goes on, and `ck harness status` shows how far it is.

**Remove the copy that CortexKit installed:**

```sh
ck harness remove claude-code
ck harness remove antigravity
ck harness remove opencode
ck harness remove pi
```

A copy you installed yourself stays. If chats are still using CortexKit's copy, end them first. OpenCode and Pi stop by themselves when they do nothing; there you only wait until no chat is working. You can still read old chats after the program is gone, except those of OpenCode: they can be read again once OpenCode is installed.

## Use the OpenCode or Pi you have

If OpenCode 2 or Pi is on your computer, CortexKit finds it, but copies, downloads and starts nothing until you need it. You need it when you:

- send a message in a chat that runs in it,
- import a chat from it, or
- run `ck harness install opencode` or `ck harness install pi`.

CortexKit then makes a copy of the program for itself and downloads four small sign-in plugins of its own. From then on you can choose the models that the program runs on your sign-ins and keys.

Your own program stays yours. CortexKit's copy has its own settings, chats and sign-ins, and changes nothing in yours. Your plugins, your configuration and your logins aren't used. Update your program whenever you like: CortexKit takes the new version by itself. A running answer has ten minutes to finish on the old one; a longer answer is cut there and goes on with the new version. Until then, new messages to other OpenCode chats wait.

`ck harness remove opencode` or `ck harness remove pi` removes CortexKit's parts. Your own program stays, and CortexKit stops using it until you need it again.

**If you have OpenCode 1**, `ck harness status` says so, for example "OpenCode 1.19.5 is too old for CortexKit. It needs OpenCode 2." You don't have to update it. `ck harness install opencode` installs an OpenCode 2 for CortexKit, and yours stays as it is. You can then import the chats of your OpenCode 1 like all others, also if you tried OpenCode 2 once and went on in OpenCode 1. If you used the same chat in both after that, CortexKit takes the version with the newer last message and mixes nothing. CortexKit converts a copy of each chat that you choose, and changes nothing in your OpenCode. A long chat can take a few minutes. If a chat can't be converted, the app says so, and the others aren't affected.

**Pi.** CortexKit needs the Pi that npm or Pi's own installer puts on your computer, and a Node.js that is new enough for it. The finished program from Pi's download page can't be used. If your Pi can't be used, `ck harness status` says why.

**Chats you run yourself.** On macOS, Linux and Windows, Setup can connect CortexKit to OpenCode 2 or Pi you run outside Alfonso. It places its plugin and checks that the app loads it. CortexKit reads your chats from the app's own store without changing them. On Windows, the app's usual settings and chat folders are under your user profile, just as on macOS and Linux.

## After you sign in to Claude or Antigravity

Signing in to CortexKit gives it your plan. It doesn't install the program that the plan runs in. So after your first sign-in:

1. Run `ck harness status`.
2. If the program is missing, install it with the command that the line names.
3. Send your message. You don't need to restart anything.

You don't need to sign in again inside Claude Code or Antigravity. If you forget the program, `ck doctor` tells you a few minutes after the sign-in that your plan needs it.

## If a chat says that its program is missing or broken

Your message wasn't sent, and your chat is still there. Run `ck harness status` and do what its line says:

- **"not installed"**: install the program with the command in the line. If it is installed, but CortexKit doesn't see it: a program that starts in your terminal by its name is found, also one from nvm, fnm, Volta or an npm folder of your own. CortexKit looks up the folders of your terminal at most every five minutes: on macOS and Linux it asks your shell, on Windows it reads the `Path` of your account and of the computer. So wait that long after an install and run `ck harness status` again. One case can't be found on Windows: fnm gives each PowerShell window a folder of its own, which no other program sees. Put the folder of the Node you use into the `Path` of your account (search for "Edit environment variables for your account" in the Start menu).
- **"it can't be used"** or **"is too old for CortexKit"**, for Pi: the line says what your Pi needs, for example a newer Node.js. Update Pi with the program you installed it with.
- **"it can't be started"** or **"this version doesn't work with CortexKit"**: run the command in the line. CortexKit then installs a copy of its own and uses it while yours doesn't work. If the line has no command, install or update that program yourself.
- **"the last install didn't work"**: the line says why, for example that the disk is full, and what to do.
- **"switched off in Alfonso's settings"**: switch the program on in the Alfonso app, in Settings, then Third-Party Harnesses. Installing it again doesn't help.

Then send the message again. The chat goes on where it was.

## Settings

In the Alfonso app: Settings, then Third-Party Harnesses. Every setting has a default that works, so you don't have to change anything. A change applies when Third-Party Harnesses restarts, which the CortexKit service does after you save it. Changes under `/personal_apps` apply at once, without a restart. If your computer asks you to approve changes to settings, the change waits for your approval.

**If you switch a program off**, an answer it is writing stops, and new messages to its chats are refused until you switch it on again. Your old chats stay. You can still read them, except those of OpenCode: they can be read again once OpenCode is switched on. If you delete a chat while its program is off, CortexKit deletes its own records and the chat's backup at once, and the program's copy of the chat as soon as you switch the program on again.

The name in each heading is the setting's name in the settings file. [For developers](#for-developers) says where that file is.

### `/claude_code`

Settings for chats in Claude Code. While Claude Code is switched off, the app hides the other one and keeps its value.

### `/claude_code/enabled`

Whether CortexKit may run Claude Code. Switched off, chats that need it are refused. Default: on.

### `/claude_code/fork_tools`

Whether a side question about a Claude Code chat may look things up with tools that only read. Default: on.

### `/antigravity`

Settings for chats in Antigravity. While Antigravity is switched off, the app hides the other one and keeps its value.

### `/antigravity/enabled`

Whether CortexKit may run Antigravity. Switched off, chats that need it are refused. Default: on.

### `/antigravity/fork_tools`

Whether a side question about an Antigravity chat may look things up with tools that only read. Default: on.

### `/opencode2`

Settings for chats in OpenCode. They matter only if CortexKit has an OpenCode. While OpenCode is switched off, the app hides the others and keeps their values.

### `/opencode2/enabled`

Whether CortexKit may run OpenCode. Switched off, its running chats are stopped and new ones refused. Default: on.

### `/opencode2/fork_tools`

Whether a side question about an OpenCode chat may look things up with tools that only read. Default: on.

### `/opencode2/worker_server`

Whether the helpers that work for a Fonso run apart from your main chats, in an OpenCode of their own. With many helpers at work, your main chats stay faster, but the second OpenCode needs memory of its own. Chats that exist already stay where they are. Default: off.

### `/opencode2/drain_max_minutes`

How many minutes OpenCode may finish its current work before CortexKit replaces it, for example after an update. With 0, it is replaced at once. Default: 10. Allowed: 0 to 60.

### `/opencode2/enabled_providers`

Which model providers OpenCode offers, in your order, for example `["anthropic"]`. Without this setting, it offers those you have signed in to. Default: not set. Allowed: provider names in lowercase letters, digits and hyphens, each only once.

### `/opencode2/env`

Extra environment variables for OpenCode, for example `{"TZ": "UTC"}`. Never put a password or key here; names that look like one are refused. Default: none.

### `/pi`

Settings for chats in Pi. They matter only if CortexKit has a Pi. While Pi is switched off, the app hides the others and keeps their values.

### `/pi/enabled`

Whether CortexKit may run Pi. Switched off, its running chats are stopped and new ones refused. Default: on.

### `/pi/fork_tools`

Whether a side question about a Pi chat may look things up with tools that only read. Default: on.

### `/pi/sessions_max`

How many Pi programs CortexKit starts for chats at the same time. When all are taken, it stops the one that has been idle longest; its chat goes on with your next message. A lower number needs less memory. Default: 6. Allowed: 1 or more.

### `/pi/idle_stop_minutes`

After how many minutes without work CortexKit stops a chat's Pi to free memory. Your next message starts it again. Default: 2. Allowed: 1 or more.

### `/pi/drain_max_minutes`

How many minutes Pi may finish its current work before CortexKit replaces it, for example after an update. With 0, it is replaced at once. Default: 10. Allowed: 0 to 60.

### `/pi/env`

Extra environment variables for Pi, for example `{"TZ": "UTC"}`. Never put a password or key here; names that look like one are refused. Default: none.

### `/personal_apps`

Choices for CortexKit in your own OpenCode and Pi, outside Alfonso. Each entry stands for one of these apps with one folder of its settings, under the ID that CortexKit gave it. Setup writes the entries when it takes over the settings of the older plugins. Default: none, so every choice below has its own default.

### `/personal_apps/guidance`

Whether the model gets a short text about how to use Magic Context's memory. The tools stay in any case. Default: on.

### `/personal_apps/guidance_skip_marks`

Agents that shouldn't get that text: it's left out for every agent whose own text holds one of these marks. Default: `["<!-- magic-context: skip -->"]`.

### `/personal_apps/background_extensions`

Extensions that Pi loads when it works in the background, for example for summaries. Name the one that signs you in, if your sign-in comes from an extension. Only for Pi. Default: none.

### `/personal_apps/projects`

Other choices for a single project, by its project ID. What isn't set here is taken from the app's entry.

### `/personal_apps/projects/guidance`

The same as `/personal_apps/guidance`, for this project alone.

### `/personal_apps/projects/guidance_skip_marks`

The same as `/personal_apps/guidance_skip_marks`, for this project alone.

### `/carry_containment`

Whether OpenCode and Pi keep working while Third-Party Harnesses restarts, for example during an update. Switched off, they stop, and a cut answer goes on after the restart where that is possible. Claude Code and Antigravity always stop for a restart. Default: on.

### `/payer`

Settings for how the use of these programs is counted.

### `/payer/declare`

The programs that report which account paid for each request. Spending Tracker waits up to ten minutes for that report before it records a request. The costs of the other programs are counted at once. Default: all four, `["antigravity", "claude_code", "opencode", "pi"]`.

## Behind a proxy

Some company networks let programs reach the internet only through a proxy. The chats in all four programs use it, and so do the downloads of the programs. The proxy is taken from the first place that has one: CortexKit's own proxy setting, then the variables `HTTPS_PROXY` and `HTTP_PROXY`, then the network settings of macOS or Windows. If you set CortexKit up in a terminal that had such a variable, setup saved that proxy in CortexKit's own setting. Servers named in `NO_PROXY`, this computer and private addresses are reached without it.

- **If your company changes its proxy** and CortexKit's own setting names the old one, change it there, too: it is `proxy` in the settings of the CortexKit service. Then run `ck stack restart`.
- **After a change in the network settings**, where CortexKit's own setting names no proxy: Claude Code and Antigravity use the new proxy within a minute. OpenCode and Pi follow after about one or two minutes: CortexKit restarts them by itself, as soon as no answer is running. If an answer fails because the old proxy can't be reached any more, new messages wait until the restart is done. You don't have to do anything. A changed variable counts once CortexKit has started again with it.
- **A script (PAC) that chooses the proxy isn't run.** If your network has only such a script, set the two variables.
- **OpenCode can't use a SOCKS proxy.** It leaves out one that stands only in the network settings and connects directly. If a variable names one, its chats fail.
- **A Windows sign-in (NTLM) isn't supported.** A name and password in the proxy's address work.
- **A proxy that is set but wrong makes chats fail** until you correct it. They never go around it.

## Privacy

**On your computer.** Chats are kept on the computer where CortexKit runs, in files that only your user account can open. What you write goes to the provider of the model that answers, as in every chat. CortexKit gives these programs folders and settings of their own, so your own Claude Code or Antigravity chats and settings stay as they are.

**Long answers of tools.** When a tool's answer is too long for the model, CortexKit keeps the whole text in a file on this computer for up to seven days, so that the agent can look up the rest. Only your user account can open the file. It isn't encrypted, and it isn't in the backup. A chat that keeps nothing has no such files.

**Your sign-in.** It is kept in Credential Vault. Claude Code and Antigravity never get it: CortexKit adds it to each request on its way to the provider. OpenCode and Pi have a part of CortexKit inside them that asks Credential Vault for access while they work. CortexKit writes no password or key into their settings.

**Backup.** If CortexKit's backup is on, it covers your Fonsos' chats in all four programs, and every quick session whose starter asked for a backup. It doesn't cover the chats of a Fonso's helpers unless their starter asked for it, or the programs themselves, which you install again. When you delete a quick session, its backup goes too. If you have switched its program off, CortexKit deletes its own records and the backup at once, and the program's copy of the chat as soon as you switch the program on again.

**On a new computer**, CortexKit can't put your chats back into the app yet. Restoring the backup there gives you the files. Keep the backup: an update brings the rest.

**After you restored the backup on the same computer**, chats whose files are missing come back by themselves, one after the other, the most recently used first. CortexKit keeps trying until each one is back.

- **If you open a chat that isn't back yet**, it goes ahead of the others. Try again a little later.
- **The chat's folder:** a chat works in a folder. CortexKit takes the old one if it is there and belongs to the chat's project, else another folder of the project, one with the same name first. If there is none, the chat says so, and you choose one; for a project chat, one that is approved for the project.
- **A chat that you use on another computer** isn't brought back a second time. The backup may be older than the move, so CortexKit asks where each Fonso lives, also when the chat's files are here already. If the Fonso lives elsewhere, its chat waits here until the Fonso comes back.
- **Newest messages:** what was said in a chat after the last backup of the chat list is there too, as far as the chat itself was backed up.
- **What you write here after restoring** is never overwritten, and a copy that is here is never replaced by a backup that can't be read or lacks part of the chat.

**When you uninstall CortexKit or a program.** The chats stay in CortexKit's data folder: `~/.local/share/cortexkit` on macOS and Linux, `%LOCALAPPDATA%\cortexkit` on Windows. `ck harness remove` leaves them, too. If you give the computer away, delete that folder after you have uninstalled CortexKit.

**Old Antigravity copies.** When an Antigravity chat moves away and comes back with more messages, this computer keeps its newest earlier copy. A chat that a command brings back from the backup keeps the copy it replaces, too. If you delete the chat, all its copies on this computer go with it.

**What the programs may do.** The tools of a chat run with the rights of your user account. CortexKit gives a chat only the tools meant for it, but it doesn't lock the programs away from the rest of your computer.

## Troubleshooting

Start with this command, on the computer where CortexKit runs:

```sh
ck doctor
```

It checks CortexKit and says what is wrong and what to do. It also works while CortexKit doesn't run. If it asks you to send a report, look through the report first.

**All chats in these programs are refused, and each one says the same sentence.** Something keeps Third-Party Harnesses from starting, and the sentence says what. It starts by itself soon after the cause is gone, so you don't need to restart anything:

- **A setting has a value that CortexKit doesn't accept:** put it right in Settings.
- **It waits for the Credential Vault:** unlock it.
- **The disk is full, or your account can't open its data:** free some space, or give your account the rights to the folder.
- **A newer version last used this computer's chats:** update CortexKit again.

**A chat or a download says that a certificate isn't trusted, has expired or belongs to another address.** Your message wasn't sent, or nothing was downloaded. Usually an antivirus program or a company network looks into encrypted connections with a certificate of its own. CortexKit accepts it once it is on this computer's own list of trusted certificates, where whoever manages the network can put it. If the certificate has expired, check this computer's clock. If it belongs to another address, you may be on a Wi-Fi that wants a sign-in in the browser first.

**A chat or a download says that the proxy can't be reached, refuses the connection or wants a sign-in.** Your message wasn't sent, or nothing was downloaded. Check the proxy's address where it is set: in CortexKit's own proxy setting, in the variables `HTTPS_PROXY` and `HTTP_PROXY`, or in the network settings of macOS or Windows. If it is right, ask whoever manages the network to let CortexKit reach the provider of the model or download its programs, or to give you a name and password for the proxy. For OpenCode and Pi, a proxy that can't be reached sometimes looks like a provider that can't be reached. See [Behind a proxy](#behind-a-proxy).

**A chat asks you to sign in.** The account's sign-in has ended. Sign in again in the Alfonso app, then send the message again. If you use a key instead of a sign-in, the provider or your company's gateway doesn't accept it any more: save a new one in the Alfonso app.

**A chat says that its folder isn't on this computer.** Your message wasn't sent. The folder was renamed, moved or deleted, or the drive it lies on isn't connected. Put the folder back where it was, or connect the drive, then send the message again.

**An answer waits because your plan's limit is used up.** It goes on by itself after the reset, or earlier if another of your accounts can take it. What it has done so far stays, and messages you send meanwhile wait behind it. If you don't want to wait, stop the answer or choose another model. After two weeks the answer ends.

**An answer stopped when CortexKit restarted.** The chat waits, then goes on by itself. If it was just using a tool, or if the wait lasts longer than two weeks, the answer ends instead. Send your message again.

**Installing a program doesn't work.** The command says why. For a failed download, check the internet connection and run it again. If the network checks each file before it lets it through, nothing seems to happen for up to five minutes. For a full disk, free some space first. If the program took too long to start, close other programs and run the command again. If CortexKit's list of tested versions ran out, no newer list could be fetched for a long time: check the internet connection, and if it works, try again later. If this computer's clock is wrong, set it right first.

**Claude Code, OpenCode or Antigravity is refused on a computer that a company manages.** The company's own rules for these programs can prevent what CortexKit needs, or send your chats to the company's own address or proxy instead of the account you chose. `ck doctor` says so, and whoever manages the computer can change it. If your company only watches how Claude Code is used, your chats work, and the company can see them as well.

**A Fonso can't move to another computer because of its program.** For OpenCode, both computers need the same version. For Pi, Claude Code and Antigravity, the new computer needs the same version or a newer one. Your own copy may have updated itself on one of the computers. Update it on the other, then move the Fonso again. Keep CortexKit itself at the same version on both computers, too: a Fonso that has changed its program once may not move to a computer with an older CortexKit. Its chat stays whole where it is.

**A Pi chat is refused because too many are running.** Wait until one has finished, or raise "Concurrent Pi sessions" in Settings.

## For developers

The module behind this page is a program called Thalamus. It runs under the CortexKit service as the module `thalamus-harness`; its program is `ck-thalamus-harness`. The [module surface](https://github.com/cortexkit/thalamus/blob/main/docs/module-surface.md) describes it in full.

### How a session runs

CortexKit decides what each session sees (its system text, tools, model and context), and the harness runs the model loop. The harness's own system text, built-in tools and automatic compaction are switched off. A model request the module can't plan is refused, never sent with the harness's own material in its place.

- Agent Coordination sends each session its plan and turns. Context and Memory Manager decides what to summarize or drop as a conversation grows. AI Model Routing chooses the account for each run; when it doesn't answer, the module never picks an account itself.
- The plan's tools run through the providers that serve them, and write tools are never available to a side question.
- A side question is answered against the request the agent had sent when the question was prepared, so that the provider can serve it from its prompt cache. That request is saved on disk, in the OpenCode 2 server's state folder or beside a Pi or Claude Code session's files. Treat those files like the conversation itself.
- A run whose model step is cut by a restart keeps its identity, waits with reason `restart`, and continues from the stored history without the half-written reply. If the host had already finished the turn, the run ends from that history. It ends `interrupted` when a tool call was in flight, when the same step was cut three times (`restart_loop`), or when it couldn't go on within 14 days (`restart_expired`; an hour in a session that isn't a person's chat).

### Where the programs come from

A harness runs only if its `enabled` setting is `true` and there is a program for it. A section in the deployment file, `config.json` in the module's data folder, can name one. It is optional. A section that is there wins, and has to name a supported version.

Without a section, each start of a process takes the first usable copy: the person's own, on `PATH`, then in `~/.local/bin`, then in Homebrew's folders and `/usr/local/bin` (on Windows `%LOCALAPPDATA%\Programs\claude-code` or `\antigravity`, and Volta's folder for Claude Code), then the one that `ck harness install` put into the module's data folder. For OpenCode, both `opencode` and `opencode2` are looked for on `PATH`, then in `~/.opencode/bin`, `~/.local/bin`, `~/.bun/bin`, `~/.npm-global/bin` and Homebrew's folders (on Windows also in npm's, Scoop's and Volta's). On Windows, npm's `claude.cmd` leads to the program in its package, as OpenCode's scripts do. If a program isn't found there, CortexKit looks in the folders of your terminal's `PATH`, too: your login shell tells them, on Windows the registry. A copy that the signed version list calls broken, or that is too old, is skipped. With no usable copy, a message is refused with `harness_not_installed` or `harness_broken`, before anything is recorded.

Pi is looked for in the same way, in these folders after `PATH`: `~/.local/bin`, `~/.pi/agent/bin`, `~/.bun/bin`, Homebrew's folders, `/usr/local/bin` and `~/.npm-global/bin` (on Windows the first three, `%APPDATA%\npm` and Volta's folder). The module never runs the `pi` it finds, which can be a script. It finds the npm package behind it and starts that package's entry with Node. Pi's finished program from its GitHub releases has no such package and can't be used. How a found Pi is set up and copied is in the [module surface](https://github.com/cortexkit/thalamus/blob/main/docs/module-surface.md#35-a-persons-own-pi).

### Supported versions

- **OpenCode 2:** The Linux staging script defaults to 2.5.1. You can also stage 2.6.0 through 2.6.7 or 2.7.0. Your own copy can be 2.3.2 or later. If [CortexKit’s signed list of harness versions](https://models.cortexkit.io/v1/harness-versions) does not name your version, `ck harness status` shows “not verified yet”.
- **Pi:** 1.6.0 and every later one, whatever its main version. Tested are 1.6.0, 1.6.1, 1.7.0, 1.8.0, 1.9.0, 1.9.1, 1.10.0, 1.11.0 and 1.12.0; a newer one runs and is labelled `not_verified_yet`, unless the signed version list calls it broken. Pi 1.12.0 needs Node 22.19 or newer.
- **Claude Code:** the pin is 2.1.358, with 2.1.357 for rollback. A deployment can also name one of the older releases that this build lists, back to 2.1.330.
- **Antigravity:** a deployment names 1.6.1, or 1.5.32 or 1.5.29 for rollback.

### OpenCode 2

Sessions share one server. With `opencode2.worker_server`, new worker sessions get a server of their own, which starts when needed and stops after two idle minutes. A session stays on the server it started on. Each server runs with a private home, configuration, data and temporary folder, with project configuration and external skills switched off. A model chosen in OpenCode's own interface is honoured.

Both servers keep attachments inline and disable OpenCode 2.6's built-in Claude context cap, so the model catalog decides. Thalamus does not select OpenCode's `persistent` model variant. OpenAI Responses images add `detail: "auto"` on the supported 2.6 releases; that does not apply to Chat Completions. In 2.6.4, Chat Completions can place a filename before media from a tool result.

A listed provider with no matching sign-in stays in `opencode2.enabled_providers`, and the module logs a warning. An empty list is allowed. When a configured sign-in fails at the server's start, health names it, its provider and method, until a later start without failures. A server that hasn't answered for 120 seconds is kept running and named degraded on health, because stopping it would end every session's turn. Disable the module and enable it again to recover.

### Pi

Pi runs headless, one process per session. The module starts Pi on demand for a session, and its next message starts it again on the same session journal. It runs the Pi that the deployment names, or else the person's own. A deployment with a `pi` section but without hosted heads refuses a session that needs a new process with `pi_sessions_not_configured`. An invalid shared agent folder degrades health with `pi_sessions_agent_invalid`, and new starts are refused until it is repaired.

Heads listed by an operator start with the module and don't count for `pi.sessions_max`. One that exits is started again after one second, waiting longer each time while starts keep failing, up to a minute. The session file must be a Pi session file whose header names a working directory. The head's agent folder, `pi-heads/<name>/agent/` in the module's data folder, must already exist, with:

- a `settings.json` that switches Pi's compaction and cache warming off (`"compaction": {"enabled": false}` and `"cacheWarming": "off"`);
- an `auth.json` with anthropic-auth's vault placeholder as its `anthropic` entry and no credentials. The only other entries allowed are the exact non-secret placeholders that Antigravity writes for `google` and Claustrum Auth writes for its supported Pi providers.

When a head's chat is released, the module stops its Pi, keeps the session file as it is, and doesn't start the head again until the chat is adopted again. `pi-head list` names such a head; use `pi-head remove` to unlist it.

A name is up to 40 lowercase letters, digits, `-` and `_`, starting with a letter or digit. `pi-head add` refuses a head that isn't like this, naming the file and setting. The sign-in packages come from `pi.plugins` in the deployment file. Only if that list is missing does the module look for exactly one `@cortexkit/pi-anthropic-auth` in `~/.pi/agent/settings.json`; without it, Pi doesn't start.

### Claude Code

Each session runs as its own headless `claude -p` process, with a private configuration folder and no user or project settings. Every model request goes through a gateway in the module, which fetches the run's credential from Credential Vault just before forwarding it, keeps it in memory for at most 60 seconds, and sends it in place of Claude Code's own key. Sessions can use Anthropic models, through a subscription or through a company gateway account that serves them. Processes stop on every module restart and start again on their session file.

### Antigravity

Antigravity runs as a session-scoped agent over the Agent Client Protocol (ACP). The module's gateway builds each model request from the session's compacted context and forwards it to Google's Cloud Code backend. Tools are served over the Model Context Protocol (MCP); `session.plan_view` lists those of the plan in effect in the order of the latest forwarded planner request, when one is available. Signing in inside Antigravity is not available.

After a change of release, in either direction, an existing chat goes on under the new one. Before the module starts the agent, it reads the chat's newest stored steps with the new release and compares them with its own record. If they differ, it refuses the start and logs which step differs.

### Settings file

The settings are in `<config home>/cortexkit/thalamus-harness.jsonc`, where `<config home>` is `$XDG_CONFIG_HOME`, or `~/.config` when that is unset. On Windows it's `%APPDATA%\cortexkit\thalamus-harness.jsonc`:

```json
{
  "claude_code": { "enabled": false },
  "pi": { "env": { "TZ": "UTC" } }
}
```

- A missing file, or `{}`, uses every default, and a setting left out keeps its default. A setting that this version doesn't know, for example one from a newer version, is left out alone and named in the health report. A known setting with a wrong value, and an explicit `null`, are refused.
- An invalid settings or deployment file leaves the module degraded: it starts no host and refuses runner requests until the file is corrected, and then starts by itself within a few seconds. Health names the file and the setting, never the value. Warnings, such as a variable the deployment overrides, are logged and don't degrade health.
- On a computer whose settings need approval, a changed file applies once it is approved on the approving device; until then the last approved settings stay in force. Before the first approval the module runs on the defaults and reports `NoApprovedConfig`.
- Variable names in `opencode2.env` and `pi.env` use uppercase letters, digits and underscores and start with a letter. Names that select executable code, belong to the launcher, look like credentials, or name vault connections or enrollment files are refused, as are values with a NUL character or a `{env:` or `{file:` token. For Pi, `PATH`, `HOME`, `PI_CODING_AGENT_DIR`, `PI_ANTHROPIC_AUTH_FILE` and names starting with `THALAMUS_` belong to the launcher, and on Windows also `USERPROFILE`, `SystemRoot`, `TEMP` and `TMP`, in any letter case. If the deployment sets the same variable, its value wins.
- `carry_containment` keeps hosts only when the CortexKit service's own setting for the module in `subc.jsonc` allows it too, and the next build can take over every running host.
- A host in `payer.declare` makes the usage reader wait up to ten minutes for each request's payer record. The gateways of Claude Code and Antigravity write those records; OpenCode 2 and Pi need auth plugins that send billing reports. The setting doesn't change how long the records are kept.

### Commands

`ck harness` asks the running module. With `--json`, each command prints the module's own replies, one per line. The exit code is 0 on success, 1 when it didn't work, and 2 for wrong arguments.

The other commands run through `ck-thalamus-harness`. In them, `<module data folder>` is `<data home>/cortexkit/thalamus-harness`, where `<data home>` is `$XDG_DATA_HOME`, or `~/.local/share` when that is unset. On Windows it's `%LOCALAPPDATA%\cortexkit\thalamus-harness`. A `<connection file>` is the one the CortexKit service writes for its clients. Session names and references come from the module's own replies and logs.

- `ck-thalamus-harness --version` prints the version and the commit it was built from. `--help` prints usage.
- `ck-thalamus-harness pi-head add --data <module data folder> --name <head> --session-file <file>` lists a Pi head for the module to run. A running module picks it up within about two seconds.
- `ck-thalamus-harness pi-head remove --data <module data folder> --name <head>` unlists a head; a running module stops it.
- `ck-thalamus-harness pi-head list --data <module data folder>` prints each listed head.
- `ck-thalamus-harness restore-agents --connection <connection file> [--session <session-ref>]... [--dry-run]` asks the running module to rebuild missing harness data from the agents' backups.
- `ck-thalamus-harness restore <folder> [--check] [--json] [--replace]` takes the chats of a backup into use, with the module stopped. Chats that are on this computer already stay, with what waits in them. If this computer's store can't be read, the command refuses, or with `--replace` sets it aside. `ck-thalamus-harness restore --undo <undo folder>` goes back. Messages that still waited in the backup are not sent by themselves.
- `ck-thalamus-harness restore-install <restored-db> [--into <dir>] [--from-backup or --rollback-snapshot]` places a restored copy over the stopped module's store. With `--from-backup`, the encrypted old messages of chats that changed their program come back with it, if the backup has them.
- `ck-thalamus-harness reclaim-lines --data <module data folder> [--dry-run]` deletes the history that live sessions no longer use from the stopped module's store and compacts the file. Try it with `--dry-run` on a copy first.
- `ck-thalamus-harness launch-digests --data <module data folder>` prints the configured kept hosts' launch digests without launching or writing anything.
- `ck-thalamus-harness stage-compatibility --holders <holder folder> --data <candidate configuration folder>` reports whether a build can keep the running hosts when it is placed, without contacting them. The holder folder is `holders/` in the module's data folder.
- `ck-thalamus-harness move-sessions --from <store> --to <store> --runner-from <module> --session <id>... [--harness <name>] [--dry-run]` copies sessions another runner hosted into this module's store, with both modules stopped.
- `ck-thalamus-harness install-moved-rows` and `install-moved-view` place a moved OpenCode 2 session's messages and first context view for the module to take in.
- `ck-thalamus-harness session-rows --harness pi --file <journal> --session <id> [--head]` reads a Pi session journal without changing it and prints its active branch.
- `ck-thalamus-harness --migration-chains` prints the store's migration versions without opening the store.

Only one command is accepted at a time, and an unknown argument is refused before anything is touched.

### What is stored where

Everything except the settings and the saved tool outputs is in the module's data folder. The stores are owner-only.

- Conversation content lives in the harnesses' own stores: the OpenCode 2 databases under `opencode2-server/` and `opencode2-worker-server/`, each Pi session's journal under `pi-sessions/`, each Claude Code session's journal under `claude-code/sessions/`, and each Antigravity chat's folder under `antigravity/`, with the agent's database and the module's copy of the steps the agent later empties.
- `antigravity/step-layouts/` holds one file for each Antigravity executable that wrote a chat, so that the chat can still be read after that executable is updated or removed.
- The module's own store keeps message indexes and digests, uploads, compaction views (which include summaries of the conversation), published event bodies, and message bodies Pi reported before its journal held them. A separate payer store records who paid for each model request.
- `tool-outputs/thalamus-harness/`, beside the module's data folder, holds the whole text of tool results that were too long for the model, unencrypted, for up to seven days. [Saved tool outputs](../module-surface.md#saved-tool-outputs) has the details.
- `harnesses/` holds the copies of the programs that CortexKit installed or made for itself.
- Host logs in `holders/` have the module's launch secrets masked, but other credentials and conversation content that a harness prints can remain in them.

Keep all of these out of diagnostic bundles, along with OpenCode's private data folder, where its own sign-in methods can save login state.

### Security limits

The module runs as the user who runs the CortexKit service. It is not a sandbox against a compromised account: protect the service, the module, its data folders and your user account as one trust boundary. Every endpoint the module and its hosts open listens only on `127.0.0.1` and needs a token of its own. OpenCode 2 and Pi auth plugins get their accounts through a relay in the module, over a socket only your user can open (a named pipe on Windows), with a token limited to the plugins configured for that process.

- Any process running as your user can read the module's owner-only files and, where the system allows, the memory of the module and its harnesses, including tokens and any credential held at that moment. It cannot act as the module towards the CortexKit service just by claiming its name.
- An auth plugin can act for every session on its own OpenCode 2 server, and can read the credentials the vault allows any other plugin on the same launch's list to read.
- On Windows, a plugin can't check who owns the vault relay's pipe before sending its token, so a local user who learns the pipe name may be able to impersonate the relay while it is down.
- A company gateway reached over plain HTTP gets its credential in clear text. The module allows plain HTTP only to a loopback address; run such a proxy as the same user.
- On macOS, and on Linux without process handles, stopping a host checks its identity and signals it in separate steps, so a process id reused in between could be signalled.
- On macOS, a same-user debugger can attach to a binary without hardened runtime, so placed binaries should be signed with it.
- The model is offered only the plan's tools. Claude Code refuses disallowed calls without a permission prompt, and a question a Pi extension asks is answered as cancelled, since no person is there to answer it. These measures don't limit what the allowed tools can do as your user.

To report a vulnerability, use GitHub's private vulnerability reporting for the `cortexkit/thalamus` repository, never a public issue.

### Platforms

On Linux and macOS the module can reconnect to an upgraded CortexKit service in place, keeping its hosts and sessions, unless its settings changed. On Windows, it keeps each harness process and everything it starts in a Windows Job Object, so closing the job ends them even if the module exits. There Claude Code runs as its native Windows executable, OpenCode 2 as its Windows build, and Pi through `node.exe` and Pi's npm package (`dist\bundle\cli.js`).

### Health

`ck health thalamus-harness --verbose` shows the module's own report. The module reports `Ok` or `Degraded` and keeps answering either way. The report has a component for each part it checks: among them its store and the store's writer lease, its settings, migrations, the CortexKit service features it needs, the message bus, host readiness, the vault relay, OpenCode 2 sign-ins and moved sessions.

- When a live session's three newest runs all ended because a model step couldn't be sent, for the same reason, health is degraded with the number of such sessions and the most common reason.
- If the vault relay can't open, OpenCode 2 and Pi still start, but their auth plugins can't reach Credential Vault. Health shows the relay as not ready, without degrading the module on its own.
- A refusal with `host_unavailable` means the host can't start sessions until it is fixed: its configuration is invalid, its version or platform is unsupported, or its executable is missing. The refusal names which.

The findings of `ck doctor` for this module are listed in the [module surface](https://github.com/cortexkit/thalamus/blob/main/docs/module-surface.md#offline-diagnostics).
