use std::path::{Path, PathBuf};

use crate::{Flags, catalogs, config, given, run};

const AGENT: &str = "\
You are setting up an n6k-fusion server with the user. After each step, run `n6k-fusion whats-next --agent` again,
until it says Done.
- Be brief. Ask one short question at a time, in plain words. Don't repeat options from --help or the schemas.
- Learn fields and flags from `n6k-fusion <command> --help`, `n6k-fusion schema connections` and
  `n6k-fusion schema perms`. Don't guess them.
- Diagnose and fix errors yourself. Ask the user only for what you cannot find.
";

/// What to do, and what an agent doing it is told besides.
struct Step {
    text: String,
    agent: &'static str,
}

impl Step {
    fn new(text: impl Into<String>, agent: &'static str) -> Self {
        Self { text: text.into(), agent }
    }

    fn shown(&self, agent: bool) -> String {
        match agent && !self.agent.is_empty() {
            true => format!("{}\n{}", self.text, self.agent),
            false => self.text.clone(),
        }
    }
}

fn connect() -> Step {
    Step::new(
        "\
Setting up n6k-fusion takes three steps:

1. connections.yml: the data to serve (databases, files, other n6k servers) and how to reach it
2. sign-in: how users prove who they are (your company's single sign-on, a shared key, or none)
3. perms.yml: what each user may see or change (which tables, and which rows)

These go in one folder, with a .env of settings.
---
Create connections.yml: the data sources to serve.

Run: n6k-fusion schema connections   to see its fields
Run: n6k-fusion inspect              to test the connections

Add to .env: N6K_FUSION_CONNECTIONS=connections.yml
",
        "\
If you have not yet: tell the user the overview above, in these words, then ask which folder to set up in, and run
whats-next again from that folder.
Then ask the user: What data do you want to connect?
Never ask for a secret's value: ask which environment variable holds it, and write ${NAME}.
Show the user connections.yml before you write it, and wait for their approval.
",
    )
}

fn auth() -> Step {
    Step::new(
        "\
Choose how clients sign in. Add one to .env:

  N6K_FUSION_OIDC_ISSUER_URL=...   single sign-on
  N6K_FUSION_API_KEY=...           a shared key
  N6K_FUSION_NO_AUTH=true          no sign-in, this machine only
",
        "\
Ask the user: Does your company use single sign-on (Okta, Google, Microsoft Entra, Auth0, Keycloak, ...)?
If so, ask for its sign-in URL.
",
    )
}

fn oidc_client() -> Step {
    Step::new(
        "\
Set the sign-in client.

Run: n6k-fusion oidc discover   to see what the issuer needs

Add to .env: N6K_FUSION_OIDC_CLIENT_ID=... and N6K_FUSION_OIDC_AUDIENCE=...
",
        "Ask the user for the client ID and audience, from their sign-in provider's settings.\n",
    )
}

fn sign_in() -> Step {
    Step::new(
        "Sign in.\n\nRun: n6k-fusion oidc login   and open the URL it prints\n",
        "Run it in the background from this folder. Give the user the sign-in URL it prints, and wait for them.\n",
    )
}

fn perms() -> Step {
    Step::new(
        "\
Create perms.yml: what clients may do with each table.

Run: n6k-fusion inspect --perms-template > perms.yml   to list every table, none granted

Add to .env: N6K_FUSION_PERMS=perms.yml
",
        "",
    )
}

fn grants(oidc: bool) -> Step {
    let mut text = "\
Grant access in perms.yml.

Run: n6k-fusion schema perms   to see its fields
"
    .to_owned();
    if oidc {
        text.push_str(
            "\
Run: n6k-fusion oidc perms   to see what a signed-in user is served
",
        );
    }
    Step::new(text, if oidc { GRANTS_OIDC } else { GRANTS })
}

const GRANTS_OIDC: &str = "\
Nothing is granted yet, so nobody can see any data. Tell the user that, and the two ways to open it up:
- let everyone read some or all tables
- limit each table to the rows each user may see

For the second, compare the claims `oidc login` printed with the tables' columns. Where a claim and a column hold
the same kind of value, use that as the example and ask whether users should only see their own rows. Keep it short.
Show the user perms.yml before you write it, and wait for their approval.
";

const GRANTS: &str = "\
Nothing is granted yet, so nobody can see any data. Tell the user that, and ask which tables everyone may read.
Keep it short.
Show the user perms.yml before you write it, and wait for their approval.
";

fn done() -> Step {
    Step::new(
        "\
Done. Run the server with:

    n6k-fusion
",
        "\
Start the server in the background, then run `n6k-fusion sql --server n6k://localhost:8080` from this folder,
and tell the user what it served. Stop the server.
Tell the user that DuckDB clients sign in once with `n6k-fusion auth login --duckdb localhost:8080`.
End with exactly: \"Done. Run the server with:\" and the start command.
",
    )
}

fn saved(variable: &str, file: &Path) -> Step {
    Step::new(format!("Add {variable}={} to .env.\n", file.display()), "")
}

fn fix(problems: &str) -> Step {
    Step::new(format!("Fix these, then run whats-next again:\n{problems}\n"), "")
}

pub fn all(agent: bool) -> String {
    let steps = [connect(), auth(), oidc_client(), sign_in(), perms(), grants(true), done()];
    let mut shown: Vec<String> = steps.iter().map(|step| step.shown(agent)).collect();
    if agent {
        shown.insert(0, AGENT.to_owned());
    }
    shown.join("---\n")
}

pub async fn whats_next(flags: Flags, agent: bool) -> Result<String, String> {
    let step = next(flags).await?;
    Ok(if agent { format!("{AGENT}---\n{}", step.shown(true)) } else { step.shown(false) })
}

async fn next(mut flags: Flags) -> Result<Step, String> {
    let connections = flags.connections.clone().unwrap_or_else(|| PathBuf::from("connections.yml"));
    let perms_file = flags.perms.clone().unwrap_or_else(|| PathBuf::from("perms.yml"));
    if !connections.exists() {
        return Ok(connect());
    }
    if flags.connections.is_none() {
        return Ok(saved("N6K_FUSION_CONNECTIONS", &connections));
    }
    let (_, problems) = catalogs::described(&config::load_connections(&connections, flags.sandbox)?).await;
    if !problems.is_empty() {
        return Ok(fix(&problems.join("\n")));
    }
    let oidc = given(&flags.oidc_issuer_url).is_some();
    if !oidc && given(&flags.api_key).is_none() && !flags.no_auth {
        return Ok(auth());
    }
    if oidc && (given(&flags.oidc_client_id).is_none() || given(&flags.oidc_audience).is_none()) {
        return Ok(oidc_client());
    }
    if oidc && std::env::var("N6K_FUSION_OIDC_ACCESS_TOKEN").is_err() {
        return Ok(sign_in());
    }
    if !perms_file.exists() {
        return Ok(perms());
    }
    if flags.perms.is_none() {
        return Ok(saved("N6K_FUSION_PERMS", &perms_file));
    }
    flags.check = true;
    match run(flags).await {
        Ok(()) => Ok(done()),
        Err(why) if why.contains("nothing of it is granted") => Ok(grants(oidc)),
        Err(why) => Ok(fix(&why)),
    }
}
