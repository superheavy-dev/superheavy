//! The AWS calls of a deployment: the stack, the key parameter, the mirror bucket, Run Command on
//! the VM, and the tag sweep.

use std::collections::HashSet;
use std::time::Duration;

use aws_config::{BehaviorVersion, Region, SdkConfig};
use aws_sdk_cloudformation::types::{
    Capability, OnFailure, Parameter, Stack, StackStatus, Tag as StackTag,
};
use aws_sdk_ssm::types::{CommandInvocationStatus, ParameterType, Tag as ParameterTag};

use crate::names::{Deployment, TAG};

/// Every AWS region Snowflake runs in, where `deploy tunnel` and `deploy destroy` look for a
/// deployment when the profile's own region has none.
/// <https://docs.snowflake.com/en/user-guide/intro-regions>
const SNOWFLAKE_REGIONS: [&str; 21] = [
    "us-east-1",
    "us-east-2",
    "us-west-2",
    "ca-central-1",
    "sa-east-1",
    "eu-west-1",
    "eu-west-2",
    "eu-west-3",
    "eu-central-1",
    "eu-central-2",
    "eu-north-1",
    "ap-northeast-1",
    "ap-northeast-2",
    "ap-northeast-3",
    "ap-south-1",
    "ap-southeast-1",
    "ap-southeast-2",
    "ap-southeast-3",
    "me-central-1",
    "us-gov-west-1",
    "af-south-1",
];

type Error = Box<dyn std::error::Error + Send + Sync>;

pub async fn config(region: Option<String>) -> SdkConfig {
    let loader = aws_config::defaults(BehaviorVersion::latest());
    match region {
        Some(region) => loader.region(Region::new(region)).load().await,
        None => loader.load().await,
    }
}

pub struct Caller {
    pub account: String,
    pub arn: String,
}

pub async fn caller(config: &SdkConfig) -> Result<Caller, Error> {
    let identity = aws_sdk_sts::Client::new(config)
        .get_caller_identity()
        .send()
        .await
        .map_err(|e| format!("reading your AWS identity: {}", sdk_message(&e)))?;
    Ok(Caller {
        account: identity.account().unwrap_or_default().to_string(),
        arn: identity.arn().unwrap_or_default().to_string(),
    })
}

pub fn sdk_message<E, R>(error: &aws_sdk_sts::error::SdkError<E, R>) -> String
where
    E: aws_sdk_sts::error::ProvideErrorMetadata + std::error::Error + 'static,
    R: std::fmt::Debug,
{
    use aws_sdk_sts::error::SdkError;
    match error {
        SdkError::ServiceError(e) => e
            .err()
            .message()
            .map(str::to_string)
            .unwrap_or_else(|| e.err().to_string()),
        other => {
            let mut text = other.to_string();
            let mut source = std::error::Error::source(other);
            while let Some(s) = source {
                text = format!("{text}: {s}");
                source = s.source();
            }
            text
        }
    }
}

pub struct Aws {
    pub config: SdkConfig,
    pub region: String,
    cfn: aws_sdk_cloudformation::Client,
    ssm: aws_sdk_ssm::Client,
    s3: aws_sdk_s3::Client,
    tagging: aws_sdk_resourcegroupstagging::Client,
}

impl Aws {
    pub fn new(config: SdkConfig) -> Self {
        Self {
            region: config.region().map(|r| r.to_string()).unwrap_or_default(),
            cfn: aws_sdk_cloudformation::Client::new(&config),
            ssm: aws_sdk_ssm::Client::new(&config),
            s3: aws_sdk_s3::Client::new(&config),
            tagging: aws_sdk_resourcegroupstagging::Client::new(&config),
            config,
        }
    }

    /// The deployment's stack in the profile's region, else in the first region Snowflake runs in
    /// that has it.
    pub async fn find(deployment: &Deployment) -> Result<Option<(Self, Stack)>, Error> {
        let home = Self::new(config(None).await);
        if let Some(stack) = home.stack(deployment).await? {
            return Ok(Some((home, stack)));
        }
        let mut lookups = Vec::new();
        for region in SNOWFLAKE_REGIONS {
            if region == home.region {
                continue;
            }
            lookups.push(tokio::spawn({
                let deployment = deployment.clone();
                async move {
                    let aws = Self::new(config(Some(region.to_string())).await);
                    let stack = aws.stack(&deployment).await.ok().flatten();
                    stack.map(|stack| (aws, stack))
                }
            }));
        }
        for lookup in lookups {
            if let Ok(Some(found)) = lookup.await {
                return Ok(Some(found));
            }
        }
        Ok(None)
    }

    pub async fn stack(&self, deployment: &Deployment) -> Result<Option<Stack>, Error> {
        match self
            .cfn
            .describe_stacks()
            .stack_name(deployment.stack())
            .send()
            .await
        {
            Ok(out) => Ok(out.stacks().first().cloned()),
            Err(e) if sdk_message(&e).contains("does not exist") => Ok(None),
            Err(e) => Err(format!("reading the stack: {}", sdk_message(&e)).into()),
        }
    }

    pub async fn create_stack(
        &self,
        deployment: &Deployment,
        template: &str,
        parameters: &[(&str, String)],
    ) -> Result<(), Error> {
        let mut request = self
            .cfn
            .create_stack()
            .stack_name(deployment.stack())
            .template_body(template)
            .capabilities(Capability::CapabilityNamedIam)
            .on_failure(OnFailure::Delete)
            .timeout_in_minutes(15)
            .tags(
                StackTag::builder()
                    .key(TAG)
                    .value(deployment.name())
                    .build(),
            );
        for (key, value) in parameters {
            request = request.parameters(
                Parameter::builder()
                    .parameter_key(*key)
                    .parameter_value(value)
                    .build(),
            );
        }
        request
            .send()
            .await
            .map_err(|e| format!("creating the stack: {}", sdk_message(&e)))?;
        Ok(())
    }

    pub async fn delete_stack(&self, deployment: &Deployment) -> Result<(), Error> {
        self.cfn
            .delete_stack()
            .stack_name(deployment.stack())
            .send()
            .await
            .map_err(|e| format!("deleting the stack: {}", sdk_message(&e)))?;
        Ok(())
    }

    /// Waits until the stack is no longer in progress, calling EVENT with each new stack event,
    /// oldest first. Returns the settled stack, or `None` once it is deleted.
    pub async fn settle(
        &self,
        deployment: &Deployment,
        mut event: impl FnMut(&str, &str, &str),
    ) -> Result<Option<Stack>, Error> {
        let mut seen = HashSet::new();
        let mut first = true;
        loop {
            let Some(stack) = self.stack(deployment).await? else {
                return Ok(None);
            };
            if let Ok(out) = self
                .cfn
                .describe_stack_events()
                .stack_name(stack.stack_id().unwrap_or_default())
                .send()
                .await
            {
                let mut new = Vec::new();
                for e in out.stack_events() {
                    if seen.insert(e.event_id().unwrap_or_default().to_string()) && !first {
                        new.push(e.clone());
                    }
                }
                for e in new.iter().rev() {
                    event(
                        e.logical_resource_id().unwrap_or_default(),
                        e.resource_status().map(|s| s.as_str()).unwrap_or_default(),
                        e.resource_status_reason().unwrap_or_default(),
                    );
                }
            }
            first = false;
            let status = stack.stack_status().cloned();
            match status {
                Some(StackStatus::DeleteComplete) => return Ok(None),
                Some(s) if !s.as_str().ends_with("_IN_PROGRESS") => return Ok(Some(stack)),
                _ => tokio::time::sleep(Duration::from_secs(5)).await,
            }
        }
    }

    pub async fn get_key(&self, deployment: &Deployment) -> Result<Option<String>, Error> {
        match self
            .ssm
            .get_parameter()
            .name(deployment.key_parameter())
            .with_decryption(true)
            .send()
            .await
        {
            Ok(out) => Ok(out.parameter().and_then(|p| p.value()).map(str::to_string)),
            Err(e)
                if e.as_service_error()
                    .is_some_and(|e| e.is_parameter_not_found()) =>
            {
                Ok(None)
            }
            Err(e) => Err(format!("reading the key parameter: {}", sdk_message(&e)).into()),
        }
    }

    pub async fn put_key(&self, deployment: &Deployment, pem: &str) -> Result<(), Error> {
        self.ssm
            .put_parameter()
            .name(deployment.key_parameter())
            .description("Private key of the Snowflake user superheavy sync signs in as")
            .value(pem.trim_end())
            .r#type(ParameterType::SecureString)
            .tags(
                ParameterTag::builder()
                    .key(TAG)
                    .value(deployment.name())
                    .build()?,
            )
            .send()
            .await
            .map_err(|e| format!("storing the key parameter: {}", sdk_message(&e)))?;
        Ok(())
    }

    pub async fn delete_key(&self, deployment: &Deployment) -> Result<bool, Error> {
        match self
            .ssm
            .delete_parameter()
            .name(deployment.key_parameter())
            .send()
            .await
        {
            Ok(_) => Ok(true),
            Err(e)
                if e.as_service_error()
                    .is_some_and(|e| e.is_parameter_not_found()) =>
            {
                Ok(false)
            }
            Err(e) => Err(format!("deleting the key parameter: {}", sdk_message(&e)).into()),
        }
    }

    pub async fn put_object(&self, bucket: &str, key: &str, body: Vec<u8>) -> Result<(), Error> {
        self.s3
            .put_object()
            .bucket(bucket)
            .key(key)
            .body(body.into())
            .send()
            .await
            .map_err(|e| format!("writing s3://{bucket}/{key}: {}", sdk_message(&e)))?;
        Ok(())
    }

    /// Deletes every object in BUCKET and returns how many there were; a bucket that is already
    /// gone has none.
    pub async fn empty_bucket(&self, bucket: &str) -> Result<usize, Error> {
        let mut deleted = 0;
        loop {
            let listed = match self.s3.list_objects_v2().bucket(bucket).send().await {
                Ok(listed) => listed,
                Err(e) if e.as_service_error().is_some_and(|e| e.is_no_such_bucket()) => {
                    return Ok(deleted);
                }
                Err(e) => return Err(format!("listing s3://{bucket}: {}", sdk_message(&e)).into()),
            };
            let objects = listed
                .contents()
                .iter()
                .filter_map(|o| o.key())
                .map(|key| {
                    aws_sdk_s3::types::ObjectIdentifier::builder()
                        .key(key)
                        .build()
                })
                .collect::<Result<Vec<_>, _>>()?;
            if objects.is_empty() {
                return Ok(deleted);
            }
            deleted += objects.len();
            self.s3
                .delete_objects()
                .bucket(bucket)
                .delete(
                    aws_sdk_s3::types::Delete::builder()
                        .set_objects(Some(objects))
                        .quiet(true)
                        .build()?,
                )
                .send()
                .await
                .map_err(|e| format!("emptying s3://{bucket}: {}", sdk_message(&e)))?;
        }
    }

    async fn delete_bucket(&self, bucket: &str) -> Result<(), Error> {
        self.empty_bucket(bucket).await?;
        match self.s3.delete_bucket().bucket(bucket).send().await {
            Ok(_) => Ok(()),
            Err(e) if sdk_message(&e).contains("does not exist") => Ok(()),
            Err(e) => Err(format!("deleting s3://{bucket}: {}", sdk_message(&e)).into()),
        }
    }

    /// Whether the VM's SSM agent is connected.
    pub async fn online(&self, instance: &str) -> bool {
        let filter = aws_sdk_ssm::types::InstanceInformationStringFilter::builder()
            .key("InstanceIds")
            .values(instance)
            .build();
        let Ok(filter) = filter else { return false };
        self.ssm
            .describe_instance_information()
            .filters(filter)
            .send()
            .await
            .ok()
            .is_some_and(|out| {
                out.instance_information_list()
                    .iter()
                    .any(|i| i.ping_status().map(|s| s.as_str()) == Some("Online"))
            })
    }

    /// Runs SCRIPT as root on INSTANCE through Run Command and returns its standard output, or
    /// its output and error when it fails.
    pub async fn run(&self, instance: &str, script: &str) -> Result<String, Error> {
        let sent = self
            .ssm
            .send_command()
            .instance_ids(instance)
            .document_name("AWS-RunShellScript")
            .parameters("commands", vec![script.to_string()])
            .send()
            .await
            .map_err(|e| format!("running a command on the VM: {}", sdk_message(&e)))?;
        let id = sent
            .command()
            .and_then(|c| c.command_id())
            .ok_or("Run Command returned no command ID")?
            .to_string();
        loop {
            tokio::time::sleep(Duration::from_secs(2)).await;
            let Ok(out) = self
                .ssm
                .get_command_invocation()
                .command_id(&id)
                .instance_id(instance)
                .send()
                .await
            else {
                continue;
            };
            match out.status() {
                Some(CommandInvocationStatus::Success) => {
                    return Ok(out
                        .standard_output_content()
                        .unwrap_or_default()
                        .to_string());
                }
                Some(
                    CommandInvocationStatus::Pending
                    | CommandInvocationStatus::InProgress
                    | CommandInvocationStatus::Delayed,
                ) => {}
                _ => {
                    return Err(format!(
                        "{}{}",
                        out.standard_output_content().unwrap_or_default(),
                        out.standard_error_content().unwrap_or_default()
                    )
                    .into());
                }
            }
        }
    }

    /// Opens an SSM session forwarding LOCAL on this machine to REMOTE on the VM's loopback, as
    /// the arguments `session-manager-plugin` takes.
    pub async fn port_forward(
        &self,
        instance: &str,
        remote: u16,
        local: u16,
    ) -> Result<Vec<String>, Error> {
        let document = "AWS-StartPortForwardingSession";
        let session = self
            .ssm
            .start_session()
            .target(instance)
            .document_name(document)
            .parameters("portNumber", vec![remote.to_string()])
            .parameters("localPortNumber", vec![local.to_string()])
            .send()
            .await
            .map_err(|e| format!("opening the tunnel: {}", sdk_message(&e)))?;
        let response = serde_json::json!({
            "SessionId": session.session_id(),
            "TokenValue": session.token_value(),
            "StreamUrl": session.stream_url(),
        });
        let request = serde_json::json!({
            "Target": instance,
            "DocumentName": document,
            "Parameters": {
                "portNumber": [remote.to_string()],
                "localPortNumber": [local.to_string()],
            },
        });
        Ok(vec![
            response.to_string(),
            self.region.clone(),
            "StartSession".into(),
            String::new(),
            request.to_string(),
            format!("https://ssm.{}.amazonaws.com", self.region),
        ])
    }

    /// Removes what still carries the deployment's tag after its stack is gone: the mirror bucket
    /// and the key parameter. Returns the ARNs of anything else still tagged.
    pub async fn sweep(&self, deployment: &Deployment) -> Result<Vec<String>, Error> {
        let mut left = Vec::new();
        let mut token = None;
        loop {
            let out = self
                .tagging
                .get_resources()
                .tag_filters(
                    aws_sdk_resourcegroupstagging::types::TagFilter::builder()
                        .key(TAG)
                        .values(deployment.name())
                        .build(),
                )
                .set_pagination_token(token)
                .send()
                .await
                .map_err(|e| format!("finding tagged resources: {}", sdk_message(&e)))?;
            for mapping in out.resource_tag_mapping_list() {
                let arn = mapping.resource_arn().unwrap_or_default();
                if let Some(bucket) = arn.strip_prefix("arn:aws:s3:::") {
                    self.delete_bucket(bucket).await?;
                } else if arn.ends_with(&format!(":parameter{}", deployment.key_parameter())) {
                    self.delete_key(deployment).await?;
                } else if arn.starts_with("arn:aws:cloudformation:") {
                    if self.stack_arn_live(arn).await {
                        left.push(arn.to_string());
                    }
                } else if !ec2_gone(&self.config, arn).await {
                    left.push(arn.to_string());
                }
            }
            token = out
                .pagination_token()
                .filter(|t| !t.is_empty())
                .map(str::to_string);
            if token.is_none() {
                return Ok(left);
            }
        }
    }
}

/// Arm64 instance types with local NVMe for the front door's cache, in order of preference.
pub const INSTANCE_TYPES: [&str; 5] = [
    "c8gd.large",
    "c7gd.large",
    "m8gd.large",
    "m7gd.large",
    "c6gd.large",
];

/// Calls the EC2 query API with PARAMS and returns the response body, success or error. The
/// deploy makes a few EC2 calls only, so it signs them itself rather than linking the EC2 SDK.
async fn ec2(config: &SdkConfig, params: &[(&str, String)]) -> Result<String, Error> {
    use aws_credential_types::provider::ProvideCredentials;
    use aws_sigv4::http_request::{SignableBody, SignableRequest, SigningSettings, sign};
    let region = config.region().ok_or("no AWS region")?.to_string();
    let credentials = config
        .credentials_provider()
        .ok_or("no AWS credentials")?
        .provide_credentials()
        .await?;
    let identity = credentials.into();
    let mut url = format!("https://ec2.{region}.amazonaws.com/?Version=2016-11-15");
    for (key, value) in params {
        url.push_str(&format!("&{key}={value}"));
    }
    let signing = aws_sigv4::sign::v4::SigningParams::builder()
        .identity(&identity)
        .region(&region)
        .name("ec2")
        .time(std::time::SystemTime::now())
        .settings(SigningSettings::default())
        .build()?
        .into();
    let signable = SignableRequest::new("GET", &url, std::iter::empty(), SignableBody::Bytes(&[]))?;
    let (instructions, _) = sign(signable, &signing)?.into_parts();
    let mut request = reqwest::Client::new().get(&url);
    for (name, value) in instructions.headers() {
        request = request.header(name, value);
    }
    Ok(request.send().await?.text().await?)
}

/// The first of INSTANCE_TYPES the region offers, and the first availability zone that offers it.
pub async fn placement(config: &SdkConfig) -> Result<(String, String), Error> {
    let mut params = vec![
        ("Action", "DescribeInstanceTypeOfferings".to_string()),
        ("LocationType", "availability-zone".to_string()),
        ("Filter.1.Name", "instance-type".to_string()),
    ];
    let keys: Vec<String> = (1..=INSTANCE_TYPES.len())
        .map(|i| format!("Filter.1.Value.{i}"))
        .collect();
    for (key, kind) in keys.iter().zip(INSTANCE_TYPES) {
        params.push((key, kind.to_string()));
    }
    let body = ec2(config, &params).await?;
    let offered = offerings(&body);
    INSTANCE_TYPES
        .iter()
        .find_map(|kind| {
            offered
                .iter()
                .filter(|(k, _)| k == kind)
                .map(|(_, zone)| zone.clone())
                .min()
                .map(|zone| (kind.to_string(), zone))
        })
        .ok_or_else(|| {
            format!(
                "this region offers none of {}: {}",
                INSTANCE_TYPES.join(", "),
                body.chars().take(300).collect::<String>()
            )
            .into()
        })
}

/// Whether the EC2 resource ARN names is gone, though the tagging index can list it for a while
/// after: a terminated instance, or an ID EC2 no longer knows.
async fn ec2_gone(config: &SdkConfig, arn: &str) -> bool {
    let Some((kind, id)) = arn.rsplit_once(':').and_then(|(_, r)| r.split_once('/')) else {
        return false;
    };
    let (action, key) = match kind {
        "instance" => ("DescribeInstances", "InstanceId.1"),
        "vpc" => ("DescribeVpcs", "VpcId.1"),
        "subnet" => ("DescribeSubnets", "SubnetId.1"),
        "security-group" => ("DescribeSecurityGroups", "GroupId.1"),
        "internet-gateway" => ("DescribeInternetGateways", "InternetGatewayId.1"),
        "route-table" => ("DescribeRouteTables", "RouteTableId.1"),
        "elastic-ip" => ("DescribeAddresses", "AllocationId.1"),
        _ => return false,
    };
    match ec2(
        config,
        &[("Action", action.to_string()), (key, id.to_string())],
    )
    .await
    {
        Ok(body) => {
            body.contains(".NotFound</Code>")
                || body.contains("<name>terminated</name>")
                || !body.contains(id)
        }
        Err(_) => false,
    }
}

fn offerings(xml: &str) -> Vec<(String, String)> {
    let field = |item: &str, tag: &str| {
        let open = format!("<{tag}>");
        let start = item.find(&open)? + open.len();
        let end = item[start..].find(&format!("</{tag}>"))? + start;
        Some(item[start..end].to_string())
    };
    xml.split("<item>")
        .skip(1)
        .filter_map(|item| Some((field(item, "instanceType")?, field(item, "location")?)))
        .collect()
}

impl Aws {
    async fn stack_arn_live(&self, arn: &str) -> bool {
        let status = self
            .cfn
            .describe_stacks()
            .stack_name(arn)
            .send()
            .await
            .ok()
            .and_then(|out| out.stacks().first().and_then(|s| s.stack_status().cloned()));
        status.is_some_and(|s| s != StackStatus::DeleteComplete)
    }
}

pub fn output(stack: &Stack, key: &str) -> Option<String> {
    stack
        .outputs()
        .iter()
        .find(|o| o.output_key() == Some(key))
        .and_then(|o| o.output_value())
        .map(str::to_string)
}

pub fn parameter(stack: &Stack, key: &str) -> Option<String> {
    stack
        .parameters()
        .iter()
        .find(|p| p.parameter_key() == Some(key))
        .and_then(|p| p.parameter_value())
        .map(str::to_string)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn offerings_are_read_from_the_ec2_response() {
        let xml = "<DescribeInstanceTypeOfferingsResponse><instanceTypeOfferingSet>\
            <item><instanceType>c8gd.large</instanceType><locationType>availability-zone</locationType><location>ap-northeast-2c</location></item>\
            <item><instanceType>c7gd.large</instanceType><locationType>availability-zone</locationType><location>ap-northeast-2b</location></item>\
            </instanceTypeOfferingSet></DescribeInstanceTypeOfferingsResponse>";
        assert_eq!(
            offerings(xml),
            [
                ("c8gd.large".to_string(), "ap-northeast-2c".to_string()),
                ("c7gd.large".to_string(), "ap-northeast-2b".to_string()),
            ]
        );
    }
}
