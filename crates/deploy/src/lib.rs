mod aws;
mod names;
mod sql;

use std::error::Error as StdError;
use std::path::Path;
use std::process::Stdio;
use std::time::{Duration, Instant};

use clap::Subcommand;
use serde_json::Value;
use sha2::{Digest, Sha256};
use superheavy_estimate::Tier;
use superheavy_estimate::connection::{self, Auth};
use superheavy_snowflake::{Client, Connection, Credential, KeyPair, sign_in_with_browser};

use crate::aws::{Aws, output, parameter};
pub use crate::names::Deployment;
use crate::names::{DASHBOARD_PORT, FRONT_DOOR_PORT, SCHEMA, aws_region};

type Error = Box<dyn StdError + Send + Sync>;

const TEMPLATE: &str = include_str!("../../../deploy/aws/superheavy.yaml");
const RELEASES: &str = "https://github.com/superheavy-dev/superheavy/releases/download";
const ARCHIVE: &str = "superheavy-aarch64-unknown-linux-musl.tar.gz";
const PLAN_KEY: &str = "mirror/control/superheavy-plan.json";
const QUERY_TAG: &str = "superheavy-deploy";
const DAYS_PER_MONTH: f64 = 30.4;
const CONFIRMATION_WAIT: Duration = Duration::from_secs(3 * 60);

pub const LONG_ABOUT: &str = "Run sync and Superheavy's server in your own cloud account, next to your \
Snowflake account.

deploy aws signs in with the same Snowflake connection as superheavy estimate and with your \
default AWS profile, shows the AWS account and region, creates a Snowflake service user for sync, \
asks you to approve the tables to cache, and creates one CloudFormation stack: a bucket for the copy, \
two roles and one VM with no inbound port. deploy tunnel forwards Superheavy's server to this machine, \
and deploy destroy removes everything deploy aws created.";

#[derive(Subcommand, Debug)]
pub enum Command {
    /// Run sync and Superheavy's server in your AWS account, in your Snowflake account's region
    Aws {
        /// Named connection from ~/.snowflake/connections.toml; its role runs the setup SQL
        #[arg(short, long)]
        connection: Option<String>,
        /// Your price per credit in US dollars [default: on-demand Enterprise list price]
        #[arg(long, value_name = "USD")]
        credit_price: Option<f64>,
        /// Name of the deployment
        #[arg(long, default_value = "trial")]
        name: Deployment,
    },
    /// Forward Superheavy's server and its dashboard to this machine
    Tunnel {
        /// Name of the deployment
        #[arg(long, default_value = "trial")]
        name: Deployment,
    },
    /// Remove a deployment from your cloud and what it created in Snowflake
    Destroy {
        /// Named connection from ~/.snowflake/connections.toml; its role drops the Snowflake objects
        #[arg(short, long)]
        connection: Option<String>,
        /// Name of the deployment
        #[arg(long, default_value = "trial")]
        name: Deployment,
    },
}

pub fn run(command: Command) -> Result<(), Box<dyn StdError>> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let result = runtime.block_on(async {
        match command {
            Command::Aws {
                connection,
                credit_price,
                name,
            } => {
                deploy(
                    connection.as_deref(),
                    credit_price.unwrap_or(superheavy_estimate::LIST_CREDIT_PRICE_USD),
                    &name,
                )
                .await
            }
            Command::Tunnel { name } => tunnel(&name).await,
            Command::Destroy { connection, name } => destroy(connection.as_deref(), &name).await,
        }
    });
    result.map_err(|e| e as Box<dyn StdError>)
}

struct Snowflake {
    client: Client,
    account: String,
    role: String,
    region: String,
}

async fn snowflake(name: Option<&str>) -> Result<Snowflake, Error> {
    let env = |key: &str| std::env::var(key).ok();
    let home = connection::snowflake_home(env).ok_or("HOME is not set")?;
    let connections = connection::load(&home)?;
    let name = name
        .map(str::to_string)
        .or_else(|| connection::default_name(&connections, env));
    let table = match &name {
        Some(name) => Some(
            connections
                .get(name)
                .ok_or_else(|| format!("no connection named {name} in {}", home.display()))?,
        ),
        None => None,
    };
    let settings = connection::resolve(table, env)?;
    let credential = match settings.auth {
        Auth::KeyPair(path) => Credential::KeyPair(KeyPair::from_pkcs8_pem_file(&path)?),
        Auth::ProgrammaticAccessToken(token) => Credential::ProgrammaticAccessToken(token),
        Auth::OAuth(token) => Credential::OAuth(token),
        Auth::Browser => {
            let account = settings.account.clone();
            let open = move |url: &str| {
                let _ = cliclack::log::info(format!(
                    "Sign in to {account} in your browser. If it does not open, visit:\n{url}"
                ));
                let opener = if cfg!(target_os = "macos") {
                    "open"
                } else {
                    "xdg-open"
                };
                let _ = std::process::Command::new(opener)
                    .arg(url)
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .spawn();
            };
            Credential::OAuth(
                sign_in_with_browser(
                    &settings.account,
                    settings.host.as_deref(),
                    &settings.role,
                    open,
                )
                .await?,
            )
        }
    };
    let mut client = Client::with_credential(
        Connection {
            account: settings.account.clone(),
            user: settings.user,
            role: settings.role.clone(),
            warehouse: settings.warehouse,
            database: "SNOWFLAKE".into(),
            schema: None,
        },
        credential,
    )?
    .with_query_tag(QUERY_TAG);
    if let Some(host) = &settings.host {
        client = client.with_host(host)?;
    }
    let row = client
        .query(
            "select current_organization_name() || '-' || current_account_name(), current_region()",
            &[],
        )
        .await?
        .into_iter()
        .next()
        .unwrap_or_default();
    let field = |i: usize| row.get(i).cloned().flatten().unwrap_or_default();
    Ok(Snowflake {
        client,
        account: field(0).to_ascii_lowercase(),
        role: settings.role,
        region: field(1),
    })
}

async fn run_sql(client: &Client, statements: &[String]) -> Result<(), String> {
    for statement in statements {
        client
            .query(statement, &[])
            .await
            .map_err(|e| format!("{statement}: {e}"))?;
    }
    Ok(())
}

fn terminal() -> Result<(), Error> {
    if console::Term::stdout().is_term() {
        Ok(())
    } else {
        Err("superheavy deploy asks before it changes anything, so it needs a terminal".into())
    }
}

fn plugin() -> Result<(), Error> {
    match std::process::Command::new("session-manager-plugin")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
    {
        Ok(_) => Ok(()),
        Err(_) => Err("the tunnel needs the AWS Session Manager plugin: install it from \
             https://docs.aws.amazon.com/systems-manager/latest/userguide/session-manager-working-with-install-plugin.html \
             and run this again"
            .into()),
    }
}

async fn binary() -> Result<(String, String), Error> {
    if let (Ok(url), Ok(sha256)) = (
        std::env::var("SUPERHEAVY_DEPLOY_BINARY_URL"),
        std::env::var("SUPERHEAVY_DEPLOY_BINARY_SHA256"),
    ) {
        return Ok((url, sha256));
    }
    let version = env!("CARGO_PKG_VERSION");
    let url = format!("{RELEASES}/v{version}/{ARCHIVE}");
    let response = reqwest::get(format!("{url}.sha256")).await?;
    if !response.status().is_success() {
        return Err(format!(
            "superheavy {version} has no release for the VM to install; install a released \
             superheavy (https://github.com/superheavy-dev/superheavy/releases) and run this again"
        )
        .into());
    }
    let text = response.text().await?;
    let sha256 = text
        .split_whitespace()
        .next()
        .filter(|h| h.len() == 64 && h.bytes().all(|b| b.is_ascii_hexdigit()))
        .ok_or_else(|| format!("{url}.sha256 holds no SHA-256"))?;
    Ok((url, sha256.to_ascii_lowercase()))
}

struct Planned {
    table: String,
    bytes: Option<u64>,
    usd_per_month: f64,
    selected: bool,
}

fn planned(plan: &Value, credit_price: f64) -> Vec<Planned> {
    plan["tables"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|t| {
            t["decision"] != "blocked"
                && t["not_eligible_because"]
                    .as_array()
                    .is_none_or(|reasons| reasons.is_empty())
        })
        .map(|t| Planned {
            table: t["table"].as_str().unwrap_or_default().to_string(),
            bytes: t["bytes"].as_u64(),
            usd_per_month: (t["removed_credits_per_day"].as_f64().unwrap_or(0.0) * credit_price
                - t["sync"]["usd_per_day"].as_f64().unwrap_or(0.0))
                * DAYS_PER_MONTH,
            selected: t["decision"] == "selected",
        })
        .collect()
}

fn plural(n: usize, noun: &str) -> String {
    if n == 1 {
        format!("1 {noun}")
    } else {
        format!("{n} {noun}s")
    }
}

fn size(bytes: Option<u64>) -> String {
    match bytes {
        Some(b) if b >= 1 << 30 => format!("{:.1} GB", b as f64 / f64::from(1u32 << 30)),
        Some(b) => format!("{:.1} MB", b as f64 / f64::from(1u32 << 20)),
        None => "size unknown".into(),
    }
}

fn sizing(hot_set_bytes: u64) -> Result<(Tier, String), Error> {
    let tier = superheavy_estimate::tier(hot_set_bytes).ok_or_else(|| {
        format!(
            "the tables hold {:.0} GB, more than the {:.0} GB one instance serves; approve fewer",
            hot_set_bytes as f64 / 1e9,
            superheavy_estimate::MAX_HOT_SET_BYTES as f64 / 1e9
        )
    })?;
    Ok((
        tier,
        format!(
            "one {} (tables {}): about {} a month at AWS us-east-1 on-demand prices while it runs",
            tier.instance,
            tier.name,
            usd(tier.usd_per_month(hot_set_bytes))
        ),
    ))
}

fn usd(value: f64) -> String {
    let rounded = value.round() as i64;
    if rounded < 0 {
        format!("-${}", -rounded)
    } else {
        format!("${rounded}")
    }
}

fn sync(args: &[&str], env: &[(&str, String)]) -> Result<(), Error> {
    let out = std::process::Command::new(std::env::current_exe()?)
        .arg("sync")
        .args(args)
        .envs(env.iter().map(|(k, v)| (k, v)))
        .env_remove("SUPERHEAVY_S3_BUCKET")
        .env_remove("SNOWFLAKE_STORAGE_INTEGRATION")
        .env_remove("SNOWFLAKE_POLICY_ROLE")
        .stdin(Stdio::null())
        .output()?;
    if out.status.success() {
        Ok(())
    } else {
        Err(format!(
            "superheavy sync {} failed:\n{}{}",
            args.first().unwrap_or(&""),
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        )
        .into())
    }
}

fn revision(path: &Path) -> Result<String, Error> {
    Ok(Sha256::digest(std::fs::read(path)?)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect())
}

async fn deploy(
    connection: Option<&str>,
    credit_price: f64,
    deployment: &Deployment,
) -> Result<(), Error> {
    terminal()?;
    cliclack::intro("Superheavy in your cloud")?;
    plugin()?;

    let spinner = cliclack::spinner();
    spinner.start("Signing in to Snowflake");
    let admin = snowflake(connection).await;
    let admin = match admin {
        Ok(admin) => {
            spinner.stop(format!("Signed in to Snowflake account {}", admin.account));
            admin
        }
        Err(e) => {
            spinner.error("Signing in to Snowflake");
            return Err(e);
        }
    };
    let region = aws_region(&admin.region).ok_or_else(|| {
        format!(
            "your Snowflake account runs in {}, not on AWS; deploy aws runs only next to an AWS \
             Snowflake account",
            admin.region
        )
    })?;
    let aws = Aws::new(aws::config(Some(region.clone())).await);
    let caller = aws::caller(&aws.config).await?;
    if !cliclack::confirm(format!(
        "Deploy into AWS account {} as {}, in {region} next to your Snowflake account?",
        caller.account, caller.arn
    ))
    .initial_value(true)
    .interact()?
    {
        cliclack::outro_cancel("Nothing was created.")?;
        return Ok(());
    }

    let pem = match aws.get_key(deployment).await? {
        Some(pem) => pem,
        None => {
            let pem = sql::new_private_key()?;
            aws.put_key(deployment, &pem).await?;
            pem
        }
    };
    let setup = sql::setup(deployment, &sql::public_key(&pem)?);
    let spinner = cliclack::spinner();
    spinner.start(format!(
        "Creating the Snowflake user {} for sync",
        deployment.snowflake()
    ));
    if let Err(e) = run_sql(&admin.client, &setup).await {
        spinner.error(format!("Role {} cannot run the setup SQL", admin.role));
        cliclack::note(
            "Ask a Snowflake admin to run this as ACCOUNTADMIN, then run superheavy deploy aws again",
            sql::block(&setup),
        )?;
        return Err(e.into());
    }
    spinner.stop(format!(
        "Created the Snowflake user {}",
        deployment.snowflake()
    ));
    let policies = network_policies(&admin.client, deployment).await;

    let schemas = logged_schemas(&admin.client, deployment).await?;
    let grants = sql::scope(deployment, &schemas, false);
    if let Err(e) = run_sql(&admin.client, &grants).await {
        cliclack::note(
            "Ask a Snowflake admin to run this, then run superheavy deploy aws again",
            sql::block(&grants),
        )?;
        return Err(e.into());
    }
    let revokes = sql::scope(deployment, &schemas, true);

    let work = tempdir()?;
    let key_path = work.join("rsa_key.p8");
    write_private(&key_path, format!("{}\n", pem.trim_end()).as_bytes())?;
    let plan_path = work.join("superheavy-plan.json");
    let plan_arg = plan_path.to_string_lossy().into_owned();
    let env = [
        ("SNOWFLAKE_ACCOUNT", admin.account.clone()),
        ("SNOWFLAKE_USER", deployment.snowflake()),
        ("SNOWFLAKE_ROLE", deployment.snowflake()),
        ("SNOWFLAKE_WAREHOUSE", deployment.warehouse()),
        ("SNOWFLAKE_DATABASE", deployment.snowflake()),
        ("SNOWFLAKE_SCHEMA", SCHEMA.into()),
        (
            "SNOWFLAKE_PRIVATE_KEY_PATH",
            key_path.to_string_lossy().into_owned(),
        ),
    ];
    let price = credit_price.to_string();
    let spinner = cliclack::spinner();
    spinner.start("Picking the tables worth caching from your access logs");
    let planned_tables = sync(
        &["plan", "--credit-price", &price, "--plan", &plan_arg],
        &env,
    )
    .and_then(|()| {
        Ok(serde_json::from_slice::<Value>(&std::fs::read(
            &plan_path,
        )?)?)
    });
    let plan = match planned_tables {
        Ok(plan) => {
            spinner.stop("Planned the cache");
            plan
        }
        Err(e) => {
            spinner.error("Planning the cache");
            let _ = std::fs::remove_dir_all(&work);
            let _ = run_sql(&admin.client, &revokes).await;
            return Err(e);
        }
    };
    let tables = planned(&plan, credit_price);
    let chosen = match choose(&schemas, &tables) {
        Ok(Some(chosen)) => chosen,
        unapproved => {
            let _ = std::fs::remove_dir_all(&work);
            let _ = run_sql(&admin.client, &revokes).await;
            unapproved?;
            cliclack::outro_cancel(format!(
                "Nothing was created in AWS. superheavy deploy destroy --name {} removes the \
                 Snowflake user it created.",
                deployment.name()
            ))?;
            return Ok(());
        }
    };
    let hot_set_bytes: u64 = tables
        .iter()
        .filter(|t| chosen.contains(&t.table))
        .filter_map(|t| t.bytes)
        .sum();
    let (tier, cost) = match sizing(hot_set_bytes) {
        Ok(sized) => sized,
        Err(e) => {
            let _ = std::fs::remove_dir_all(&work);
            let _ = run_sql(&admin.client, &revokes).await;
            return Err(e);
        }
    };
    let grants = sql::table_grants(deployment, &chosen);
    if let Err(e) = run_sql(&admin.client, &grants).await {
        cliclack::note(
            "Ask a Snowflake admin to run this, then run superheavy deploy aws again",
            sql::block(&grants),
        )?;
        let _ = std::fs::remove_dir_all(&work);
        return Err(e.into());
    }
    let unselected: Vec<&str> = chosen
        .iter()
        .filter(|c| !tables.iter().any(|t| t.selected && &t.table == *c))
        .map(String::as_str)
        .collect();
    let approved = (|| -> Result<Vec<u8>, Error> {
        if !unselected.is_empty() {
            let mut args = vec!["plan", "--credit-price", &price, "--plan", &plan_arg];
            for table in &unselected {
                args.extend(["--include", table]);
            }
            sync(&args, &env)?;
        }
        let revision = revision(&plan_path)?;
        let mut args = vec!["approve", "--revision", &revision, "--plan", &plan_arg];
        args.extend(chosen.iter().map(String::as_str));
        sync(&args, &env)?;
        Ok(std::fs::read(&plan_path)?)
    })();
    let _ = std::fs::remove_dir_all(&work);
    let approved = approved?;
    cliclack::log::success(format!(
        "Approved {}. Superheavy runs on {cost}",
        plural(chosen.len(), "table")
    ))?;

    let stack = match aws.stack(deployment).await? {
        Some(stack)
            if stack.stack_status().is_some_and(|s| {
                s.as_str().ends_with("_COMPLETE")
                    && !s.as_str().contains("ROLLBACK")
                    && !s.as_str().starts_with("DELETE")
            }) =>
        {
            cliclack::log::info(format!("Reusing the stack {}", deployment.stack()))?;
            Some(stack)
        }
        Some(stack) => {
            return Err(format!(
                "the stack {} is {}; run superheavy deploy destroy --name {} first",
                deployment.stack(),
                stack
                    .stack_status()
                    .map(|s| s.as_str())
                    .unwrap_or("in an unknown state"),
                deployment.name()
            )
            .into());
        }
        None => None,
    };
    let reused = stack.is_some();
    let stack = match stack {
        Some(stack) => stack,
        None => {
            let (url, sha256) = binary().await?;
            let (instance_type, zone) = aws::placement(&aws.config, tier.instance).await?;
            aws.create_stack(
                deployment,
                TEMPLATE,
                &stack_parameters(
                    deployment,
                    &admin.account,
                    url,
                    sha256,
                    &instance_type,
                    zone,
                ),
            )
            .await?;
            let what = format!(
                "the stack {} in {region}: a bucket, two roles and one {instance_type} VM",
                deployment.stack()
            );
            let (settled, failures) =
                watch(&aws, deployment, "CREATE", &format!("Creating {what}")).await?;
            match settled {
                Some(stack)
                    if stack.stack_status().map(|s| s.as_str()) == Some("CREATE_COMPLETE") =>
                {
                    cliclack::log::success(format!("Created {what}"))?;
                    stack
                }
                _ => {
                    return Err(format!(
                        "creating the stack failed, and CloudFormation removed what it had created:\n{}\nRun superheavy deploy aws again once it is fixed, or superheavy deploy destroy --name {} to remove the Snowflake user.",
                        failures.join("\n"),
                        deployment.name()
                    )
                    .into());
                }
            }
        }
    };
    let bucket = output(&stack, "Bucket").ok_or("the stack has no Bucket output")?;
    let instance = output(&stack, "Instance").ok_or("the stack has no Instance output")?;
    let address = output(&stack, "Address").unwrap_or_default();
    aws.put_object(&bucket, PLAN_KEY, approved).await?;

    if let Some(policies) = policies {
        cliclack::note(
            format!("A Snowflake network policy ({policies}) applies"),
            format!(
                "Snowflake sees sync and every forwarded login from {address}. Allow it before \
                 sync can sign in, for example:\n\ncreate network rule {db}.{SCHEMA}.VM mode = ingress type = ipv4 value_list = ('{address}');\nalter network policy <policy> add allowed_network_rule_list = ({db}.{SCHEMA}.VM);",
                db = deployment.snowflake()
            ),
        )?;
        cliclack::input("Press Enter once it is allowed")
            .required(false)
            .interact::<String>()?;
    }

    boot(&aws, &instance, reused).await?;
    copies(&aws, &instance, &chosen).await?;
    verify(&aws, &admin.account, deployment, &instance, &pem, &chosen).await?;

    cliclack::outro(format!(
        "Running in your cloud. Next:\n   superheavy deploy tunnel{n}    connect drivers and open the dashboard\n   superheavy deploy destroy{n}   remove all of it",
        n = if deployment.name() == "trial" {
            String::new()
        } else {
            format!(" --name {}", deployment.name())
        }
    ))?;
    Ok(())
}

async fn watch(
    aws: &Aws,
    deployment: &Deployment,
    action: &str,
    label: &str,
) -> Result<(Option<aws_sdk_cloudformation::types::Stack>, Vec<String>), Error> {
    let total = TEMPLATE.matches("\n    Type: AWS::").count();
    let spinner = cliclack::spinner();
    spinner.start(label);
    let stack_name = deployment.stack();
    let (complete, failed) = (format!("{action}_COMPLETE"), format!("{action}_FAILED"));
    let mut done = 0;
    let mut failures = Vec::new();
    let settled = aws
        .settle(deployment, |resource, status, reason| {
            if resource == stack_name {
                return;
            }
            if status == complete {
                done += 1;
                spinner.set_message(format!("{label} ({done} of {total} resources)"));
            } else if status == failed && !reason.contains("cancelled") {
                failures.push(format!("  {resource}: {reason}"));
            }
        })
        .await;
    spinner.stop(label);
    Ok((settled?, failures))
}

fn stack_parameters(
    deployment: &Deployment,
    account: &str,
    url: String,
    sha256: String,
    instance_type: &str,
    zone: String,
) -> Vec<(&'static str, String)> {
    vec![
        ("DeploymentName", deployment.name().to_string()),
        ("SnowflakeAccount", account.to_string()),
        ("SnowflakeUser", deployment.snowflake()),
        ("SnowflakeRole", deployment.snowflake()),
        ("SnowflakeWarehouse", deployment.warehouse()),
        ("SnowflakeDatabase", deployment.snowflake()),
        ("SnowflakeSchema", SCHEMA.into()),
        ("BinaryUrl", url),
        ("BinarySha256", sha256),
        ("InstanceType", instance_type.to_string()),
        ("AvailabilityZone", zone),
    ]
}

fn choose(schemas: &[String], tables: &[Planned]) -> Result<Option<Vec<String>>, Error> {
    if tables.is_empty() {
        return Err(
            "sync plan found no table it can cache: the access logs of the last 7 days \
                    name no eligible table"
                .into(),
        );
    }
    let selected: Vec<&Planned> = tables.iter().filter(|t| t.selected).collect();
    let (_, cost) = sizing(selected.iter().filter_map(|t| t.bytes).sum())?;
    let width = tables.iter().map(|t| t.table.len()).max().unwrap_or(0);
    let planned = if selected.is_empty() {
        "No table pays for itself yet; edit the tables to cache some anyway.".to_string()
    } else {
        selected
            .iter()
            .map(|t| {
                format!(
                    "  {:<width$}  {:>10}  saves {} a month",
                    t.table,
                    size(t.bytes),
                    usd(t.usd_per_month)
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
    };
    cliclack::note(
        format!(
            "Scope: the {} your access logs read",
            plural(schemas.len(), "schema")
        ),
        format!(
            "{}\n\nTables sync caches from it now:\n{planned}\n\nSuperheavy runs on {cost}",
            schemas.join(", ")
        ),
    )?;
    let mut action = cliclack::select(if selected.is_empty() {
        "Approve this scope?".to_string()
    } else {
        format!(
            "Approve this scope and its {}?",
            plural(selected.len(), "table")
        )
    });
    if !selected.is_empty() {
        action = action.item("approve", "Approve", "");
    }
    let choice = action
        .item("edit", "Edit the tables", "")
        .item("quit", "Quit", "")
        .interact()?;
    match choice {
        "approve" => Ok(Some(selected.iter().map(|t| t.table.clone()).collect())),
        "edit" => {
            let mut pick = cliclack::multiselect("Tables to cache")
                .initial_values(selected.iter().map(|t| t.table.clone()).collect());
            for t in tables {
                pick = pick.item(
                    t.table.clone(),
                    &t.table,
                    format!("{}, saves {} a month", size(t.bytes), usd(t.usd_per_month)),
                );
            }
            Ok(Some(pick.interact()?))
        }
        _ => Ok(None),
    }
}

async fn logged_schemas(client: &Client, deployment: &Deployment) -> Result<Vec<String>, Error> {
    let names = |rows: superheavy_snowflake::Rows, keys: &[&str]| -> Vec<Vec<String>> {
        let at: Vec<Option<usize>> = keys
            .iter()
            .map(|k| rows.columns.iter().position(|c| c.eq_ignore_ascii_case(k)))
            .collect();
        rows.rows
            .into_iter()
            .map(|row| {
                at.iter()
                    .map(|i| {
                        i.and_then(|i| row.get(i).cloned().flatten())
                            .unwrap_or_default()
                    })
                    .collect()
            })
            .collect()
    };
    let standard: Vec<String> = names(
        client.query_rows("show databases", &[]).await?,
        &["name", "kind"],
    )
    .into_iter()
    .filter(|r| r[1].is_empty() || r[1] == "STANDARD")
    .map(|r| r[0].clone())
    .collect();
    let existing = names(
        client.query_rows("show schemas in account", &[]).await?,
        &["database_name", "name"],
    );
    let mut schemas: Vec<String> = client
        .query(sql::LOGGED_SCHEMAS, &[])
        .await?
        .into_iter()
        .filter_map(|row| match row.as_slice() {
            [Some(db), Some(schema)]
                if standard.contains(db)
                    && *db != deployment.snowflake()
                    && schema != "INFORMATION_SCHEMA"
                    && existing.iter().any(|e| e[0] == *db && e[1] == *schema) =>
            {
                Some(format!("{}.{}", sql::ident(db), sql::ident(schema)))
            }
            _ => None,
        })
        .collect();
    schemas.sort();
    schemas.dedup();
    Ok(schemas)
}

async fn network_policies(client: &Client, deployment: &Deployment) -> Option<String> {
    let mut found = Vec::new();
    for scope in [
        "account".to_string(),
        format!("user {}", deployment.snowflake()),
    ] {
        let rows = client
            .query_rows(
                &format!("show parameters like 'NETWORK_POLICY' in {scope}"),
                &[],
            )
            .await
            .ok()?;
        let column = rows
            .columns
            .iter()
            .position(|c| c.eq_ignore_ascii_case("value"))?;
        for row in rows.rows {
            if let Some(Some(value)) = row.get(column)
                && !value.is_empty()
            {
                found.push(value.clone());
            }
        }
    }
    (!found.is_empty()).then(|| found.join(", "))
}

const BOOT: &str = r#"cloud-init status --wait >/dev/null 2>&1 || true
echo "status=$(cloud-init status 2>/dev/null | sed -n 's/^status: //p')"
grep 'superheavy-boot:' /var/log/cloud-init-output.log | tail -n 1
if ! cloud-init status 2>/dev/null | grep -q 'status: done'; then tail -n 25 /var/log/cloud-init-output.log; fi"#;

async fn boot(aws: &Aws, instance: &str, reused: bool) -> Result<(), Error> {
    let spinner = cliclack::spinner();
    spinner.start("Waiting for the VM to boot");
    let started = Instant::now();
    while !aws.online(instance).await {
        if started.elapsed() > Duration::from_secs(600) {
            spinner.error("The VM did not connect to Systems Manager within 10 minutes");
            return Err(format!(
                "the VM {instance} did not start its SSM agent; its system log is in the EC2 \
                 console under Actions > Monitor and troubleshoot > Get system log"
            )
            .into());
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
    spinner.set_message("Installing superheavy on the VM");
    let out = aws.run(instance, BOOT).await?;
    if !out.contains("status=done") {
        spinner.error("Setting up the VM failed");
        let step = out
            .lines()
            .find_map(|l| l.strip_prefix("superheavy-boot: "))
            .unwrap_or("the first step");
        return Err(format!("setting up the VM failed while {step}:\n{out}").into());
    }
    if reused {
        aws.run(instance, "systemctl restart superheavy-sync")
            .await?;
    }
    spinner.stop("The VM runs sync and Superheavy's server");
    Ok(())
}

const STATUS: &str = r#"echo "sync=$(systemctl is-active superheavy-sync) restarts=$(systemctl show -p NRestarts --value superheavy-sync) front_door=$(systemctl is-active superheavy-front-door)"
curl -fsS --max-time 5 http://127.0.0.1:8086/api/status || echo '{}'"#;

async fn copies(aws: &Aws, instance: &str, chosen: &[String]) -> Result<(), Error> {
    let spinner = cliclack::spinner();
    spinner.start(format!(
        "Copying {} into your bucket",
        plural(chosen.len(), "table")
    ));
    let started = Instant::now();
    loop {
        let out = aws.run(instance, STATUS).await?;
        let (head, json) = out.split_once('\n').unwrap_or((&out, "{}"));
        let restarts: u32 = head
            .split_whitespace()
            .find_map(|w| w.strip_prefix("restarts="))
            .and_then(|n| n.parse().ok())
            .unwrap_or(0);
        if restarts >= 3 {
            spinner.error("sync keeps failing on the VM");
            let journal = aws
                .run(
                    instance,
                    "journalctl -u superheavy-sync -n 30 --no-pager -o cat",
                )
                .await
                .unwrap_or_else(|e| e.to_string());
            return Err(
                format!("sync restarted {restarts} times; its last lines:\n{journal}").into(),
            );
        }
        let status: Value = serde_json::from_str(json.trim()).unwrap_or(Value::Null);
        let copied = chosen
            .iter()
            .filter(|table| {
                status["tables"].as_array().into_iter().flatten().any(|t| {
                    t["copied_at"].is_string()
                        && t["table"]
                            .as_str()
                            .is_some_and(|name| name.ends_with(table.as_str()))
                })
            })
            .count();
        if copied == chosen.len() {
            spinner.stop(format!(
                "Copied {} into your bucket",
                plural(copied, "table")
            ));
            return Ok(());
        }
        if started.elapsed() > Duration::from_secs(45 * 60) {
            spinner.stop(format!(
                "{copied} of {} tables copied so far; sync keeps copying, and the dashboard shows each table",
                chosen.len()
            ));
            return Ok(());
        }
        spinner.set_message(format!(
            "Copying into your bucket: {copied} of {} tables done ({} min)",
            chosen.len(),
            started.elapsed().as_secs() / 60
        ));
        tokio::time::sleep(Duration::from_secs(15)).await;
    }
}

struct Tunnel {
    _children: Vec<tokio::process::Child>,
}

impl Tunnel {
    async fn open(aws: &Aws, instance: &str, ports: &[(u16, u16)]) -> Result<Self, Error> {
        let mut children = Vec::new();
        for &(remote, local) in ports {
            let args = aws.port_forward(instance, remote, local).await?;
            children.push(
                tokio::process::Command::new("session-manager-plugin")
                    .args(args)
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .kill_on_drop(true)
                    .spawn()?,
            );
        }
        for &(_, local) in ports {
            let started = Instant::now();
            while tokio::net::TcpStream::connect(("127.0.0.1", local))
                .await
                .is_err()
            {
                if started.elapsed() > Duration::from_secs(30) {
                    return Err(
                        format!("the tunnel to port {local} did not open within 30 s").into(),
                    );
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
        Ok(Self {
            _children: children,
        })
    }
}

fn free_port() -> Result<u16, Error> {
    Ok(std::net::TcpListener::bind("127.0.0.1:0")?
        .local_addr()?
        .port())
}

fn login_token(account: &str, user: &str, pem: &str) -> Result<String, Error> {
    let fingerprint = KeyPair::from_pkcs8_pem(pem)?.fingerprint().to_string();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_secs();
    let (account, user) = (account.to_ascii_uppercase(), user.to_ascii_uppercase());
    let claims = serde_json::json!({
        "iss": format!("{account}.{user}.{fingerprint}"),
        "sub": format!("{account}.{user}"),
        "iat": now,
        "exp": now + 300,
    });
    Ok(jsonwebtoken::encode(
        &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::RS256),
        &claims,
        &jsonwebtoken::EncodingKey::from_rsa_pem(pem.as_bytes())?,
    )?)
}

struct Driver {
    http: reqwest::Client,
    base: String,
    token: String,
}

impl Driver {
    async fn login(
        port: u16,
        account: &str,
        deployment: &Deployment,
        pem: &str,
    ) -> Result<Self, Error> {
        let http = reqwest::Client::new();
        let base = format!("http://127.0.0.1:{port}");
        let user = deployment.snowflake();
        let answer: Value = http
            .post(format!(
                "{base}/session/v1/login-request?warehouse={}&databaseName={user}&schemaName={SCHEMA}&roleName={user}",
                deployment.warehouse()
            ))
            .json(&serde_json::json!({"data": {
                "ACCOUNT_NAME": account.to_ascii_uppercase(),
                "LOGIN_NAME": user,
                "AUTHENTICATOR": "SNOWFLAKE_JWT",
                "TOKEN": login_token(account, &user, pem)?,
                "CLIENT_APP_ID": "superheavy",
                "CLIENT_APP_VERSION": env!("CARGO_PKG_VERSION"),
            }}))
            .send()
            .await?
            .json()
            .await?;
        let token = answer["data"]["token"]
            .as_str()
            .filter(|_| answer["success"] == true)
            .ok_or_else(|| {
                format!(
                    "signing in through Superheavy's server failed: {}",
                    answer["message"].as_str().unwrap_or("no message")
                )
            })?
            .to_string();
        Ok(Self { http, base, token })
    }

    async fn query(&self, sql: &str) -> Result<(String, Option<String>), Error> {
        let response = self
            .http
            .post(format!(
                "{}/queries/v1/query-request?requestId={}",
                self.base,
                uuid::Uuid::new_v4()
            ))
            .header(
                "authorization",
                format!("Snowflake Token=\"{}\"", self.token),
            )
            .header("accept", "application/snowflake")
            .json(&serde_json::json!({"sqlText": sql, "asyncExec": false}))
            .send()
            .await?;
        let source = response
            .headers()
            .get("x-superheavy-source")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_string();
        let answer: Value = response.json().await?;
        if answer["success"] != true {
            return Err(
                format!("{sql}: {}", answer["message"].as_str().unwrap_or("failed")).into(),
            );
        }
        let value = answer["data"]["rowset"][0][0].as_str().map(str::to_string);
        Ok((source, value))
    }
}

async fn verify(
    aws: &Aws,
    account: &str,
    deployment: &Deployment,
    instance: &str,
    pem: &str,
    chosen: &[String],
) -> Result<(), Error> {
    let table = chosen.first().ok_or("no table was approved")?;
    let spinner = cliclack::spinner();
    spinner.start("Running one statement through Superheavy's server");
    let port = free_port()?;
    let _tunnel = Tunnel::open(aws, instance, &[(FRONT_DOOR_PORT, port)]).await?;
    let driver = Driver::login(port, account, deployment, pem).await?;
    driver.query("select 1").await?;
    let statement = format!("select count(*) from {table}");
    let deadline = Instant::now() + CONFIRMATION_WAIT;
    let (source, count) = loop {
        let (source, count) = driver.query(&statement).await?;
        let unconfirmed = source
            .strip_prefix("live; reason=")
            .is_some_and(|reason| reason == "no_common_instant" || reason.starts_with("stale:"));
        if !unconfirmed || Instant::now() >= deadline {
            break (source, count);
        }
        spinner.set_message("Waiting for sync to confirm the copy still matches Snowflake");
        tokio::time::sleep(Duration::from_secs(10)).await;
    };
    let count = count.map(|c| format!(" returned {c}")).unwrap_or_default();
    match source.as_str() {
        "mirror" => spinner.stop(format!(
            "{statement}{count}, answered from the copy in your bucket"
        )),
        other => spinner.stop(format!(
            "{statement}{count}, answered by Snowflake ({})",
            other
                .strip_prefix("live; reason=")
                .unwrap_or("no reason given")
        )),
    }
    Ok(())
}

async fn tunnel(deployment: &Deployment) -> Result<(), Error> {
    plugin()?;
    let (aws, stack) = Aws::find(deployment).await?.ok_or_else(|| {
        format!(
            "no deployment named {} in your AWS account; superheavy deploy aws creates it",
            deployment.name()
        )
    })?;
    let instance = output(&stack, "Instance").ok_or("the stack has no Instance output")?;
    let account = parameter(&stack, "SnowflakeAccount").unwrap_or_else(|| "<account>".into());
    let tunnel = Tunnel::open(
        &aws,
        &instance,
        &[
            (FRONT_DOOR_PORT, FRONT_DOOR_PORT),
            (DASHBOARD_PORT, DASHBOARD_PORT),
        ],
    )
    .await?;
    println!(
        "Superheavy: 127.0.0.1:{FRONT_DOOR_PORT} on this machine, plain HTTP through an encrypted tunnel
Dashboard:  http://127.0.0.1:{DASHBOARD_PORT}/

Keep your driver's account, user and sign-in; change host, port and protocol:
  Python  snowflake.connector.connect(account=\"{account}\", host=\"127.0.0.1\", port={FRONT_DOOR_PORT}, protocol=\"http\", ...)
  JDBC    jdbc:snowflake://127.0.0.1:{FRONT_DOOR_PORT}/?account={account}&ssl=off
  Go      gosnowflake.Config{{Account: \"{account}\", Host: \"127.0.0.1\", Port: {FRONT_DOOR_PORT}, Protocol: \"http\"}}

Press Ctrl-C to close the tunnel."
    );
    tokio::signal::ctrl_c().await?;
    drop(tunnel);
    Ok(())
}

async fn destroy(connection: Option<&str>, deployment: &Deployment) -> Result<(), Error> {
    terminal()?;
    cliclack::intro("Remove Superheavy from your cloud")?;
    let admin = snowflake(connection).await?;
    let region = aws_region(&admin.region);
    let home = Aws::new(aws::config(region).await);
    let found = match home.stack(deployment).await? {
        Some(stack) => Some((home, stack)),
        None => Aws::find(deployment).await?,
    };
    let caller_config = match &found {
        Some((aws, _)) => aws.config.clone(),
        None => aws::config(aws_region(&admin.region)).await,
    };
    let caller = aws::caller(&caller_config).await?;
    let summary = match &found {
        Some((aws, _)) => format!(
            "This removes the stack {} in AWS account {} ({}): the VM, the bucket with the copy and its \
             roles. Clients pointed at its server stop working; repoint them at Snowflake \
             first (https://superheavy.dev/docs/rollback).",
            deployment.stack(),
            caller.account,
            aws.region
        ),
        None => format!(
            "No stack {} is left in AWS account {}; this removes what remains of it.",
            deployment.stack(),
            caller.account
        ),
    };
    cliclack::log::warning(summary)?;
    let name = deployment.name().to_string();
    let typed: String = cliclack::input(format!("Type {name} to remove it"))
        .validate(move |input: &String| {
            if input.trim() == name {
                Ok(())
            } else {
                Err("type the deployment name exactly")
            }
        })
        .interact()?;
    debug_assert_eq!(typed.trim(), deployment.name());

    let aws = match found {
        Some((aws, stack)) => {
            let instance = output(&stack, "Instance");
            if let Some(instance) = &instance
                && aws.online(instance).await
            {
                let spinner = cliclack::spinner();
                spinner.start("Turning the bypass on and stopping sync");
                let stopped = tokio::time::timeout(
                    Duration::from_secs(90),
                    aws.run(
                        instance,
                        "sudo -u superheavy HOME=/var/lib/superheavy /usr/local/bin/superheavy bypass on /etc/superheavy/front-door.toml; systemctl stop superheavy-sync",
                    ),
                )
                .await;
                match stopped {
                    Ok(Ok(_)) => spinner.stop("Bypass on, sync stopped"),
                    _ => spinner.stop("The VM did not answer; removing it anyway"),
                }
            }
            if let Some(bucket) = output(&stack, "Bucket") {
                let spinner = cliclack::spinner();
                spinner.start(format!("Emptying s3://{bucket}"));
                let n = aws.empty_bucket(&bucket).await?;
                spinner.stop(format!(
                    "Emptied s3://{bucket} ({n} objects, a copy of Snowflake data)"
                ));
            }
            aws.delete_stack(deployment).await?;
            let (settled, failures) = watch(
                &aws,
                deployment,
                "DELETE",
                &format!("Deleting the stack {}", deployment.stack()),
            )
            .await?;
            if let Some(stack) = settled {
                return Err(format!(
                    "the stack is {}:\n{}\nRun superheavy deploy destroy again once it is fixed.",
                    stack
                        .stack_status()
                        .map(|s| s.as_str())
                        .unwrap_or("not deleted"),
                    failures.join("\n")
                )
                .into());
            }
            cliclack::log::success(format!("Deleted the stack {}", deployment.stack()))?;
            aws
        }
        None => Aws::new(caller_config),
    };
    aws.delete_key(deployment).await?;
    let left = aws.sweep(deployment).await?;
    if left.is_empty() {
        cliclack::log::success(format!(
            "Nothing tagged {}={} is left in {}",
            names::TAG,
            deployment.name(),
            aws.region
        ))?;
    } else {
        cliclack::log::warning(format!(
            "Still tagged {}={} (the tagging index can lag deletions by a few minutes):\n{}",
            names::TAG,
            deployment.name(),
            left.join("\n")
        ))?;
    }

    let teardown = sql::teardown(deployment);
    match run_sql(&admin.client, &teardown).await {
        Ok(()) => cliclack::log::success(format!(
            "Dropped the Snowflake user, role, warehouse and database {}",
            deployment.snowflake()
        ))?,
        Err(e) => {
            cliclack::log::error(e)?;
            cliclack::note("Ask a Snowflake admin to run this", sql::block(&teardown))?;
        }
    }
    cliclack::outro("Removed.")?;
    Ok(())
}

fn tempdir() -> Result<std::path::PathBuf, Error> {
    let dir = std::env::temp_dir().join(format!("superheavy-deploy-{}", std::process::id()));
    std::fs::create_dir_all(&dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(dir)
}

fn write_private(path: &Path, bytes: &[u8]) -> Result<(), Error> {
    use std::io::Write;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)?.write_all(bytes)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_approved_tables_pick_the_instance_and_price_the_estimate_shows() {
        let (small, cost) = sizing(40_000_000_000).unwrap();
        assert_eq!(small.instance, "c8gd.xlarge");
        assert_eq!(
            cost,
            "one c8gd.xlarge (tables up to 100 GB): about $144 a month at AWS us-east-1 \
             on-demand prices while it runs"
        );
        assert_eq!(sizing(0).unwrap().0.instance, "c8gd.xlarge");
        assert_eq!(sizing(100_000_000_000).unwrap().0.instance, "c8gd.xlarge");
        assert_eq!(sizing(100_000_000_001).unwrap().0.instance, "m7gd.2xlarge");
        assert_eq!(sizing(500_000_000_000).unwrap().0.instance, "m7gd.2xlarge");
        assert!(sizing(500_000_000_001).is_err());
    }

    fn template_parameters() -> Vec<(String, bool)> {
        let section = TEMPLATE
            .split("\nParameters:\n")
            .nth(1)
            .and_then(|rest| rest.split("\n\n").next())
            .unwrap();
        let mut parameters: Vec<(String, bool)> = Vec::new();
        for line in section.lines() {
            if let Some(name) = line.strip_prefix("  ").and_then(|l| l.strip_suffix(':'))
                && !name.starts_with(' ')
            {
                parameters.push((name.to_string(), false));
            } else if line.trim_start().starts_with("Default:") {
                parameters.last_mut().unwrap().1 = true;
            }
        }
        parameters
    }

    #[test]
    fn the_stack_gets_every_parameter_the_template_needs_and_no_other() {
        let passed: Vec<&str> = stack_parameters(
            &Deployment::parse("trial").unwrap(),
            "myorg-myaccount",
            "https://example.com/a.tar.gz".into(),
            "0".repeat(64),
            "c8gd.large",
            "us-east-1a".into(),
        )
        .iter()
        .map(|(k, _)| *k)
        .collect();
        let declared = template_parameters();
        assert!(declared.len() > 5);
        for (name, defaulted) in &declared {
            assert!(
                *defaulted || passed.contains(&name.as_str()),
                "{name} is never passed"
            );
        }
        for name in passed {
            assert!(
                declared.iter().any(|(d, _)| d == name),
                "{name} is not in the template"
            );
        }
    }

    #[test]
    fn the_template_fits_in_a_create_stack_request() {
        assert!(TEMPLATE.len() < 51_200);
    }
}
