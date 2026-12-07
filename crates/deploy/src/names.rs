//! Names of everything one deployment creates, derived from its name so that `deploy tunnel` and
//! `deploy destroy` find them from any machine.

pub const TAG: &str = "superheavy:deployment";
pub const SCHEMA: &str = "SYNC";
pub const FRONT_DOOR_PORT: u16 = 8085;
pub const DASHBOARD_PORT: u16 = 8086;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Deployment(String);

impl Deployment {
    pub fn parse(name: &str) -> Result<Self, String> {
        let valid = name.len() <= 20
            && name.starts_with(|c: char| c.is_ascii_lowercase())
            && name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
        if valid {
            Ok(Self(name.to_string()))
        } else {
            Err(format!(
                "{name:?} is not a deployment name: use up to 20 lowercase letters, digits and \
                 hyphens, starting with a letter"
            ))
        }
    }

    pub fn name(&self) -> &str {
        &self.0
    }

    pub fn stack(&self) -> String {
        format!("superheavy-{}", self.0)
    }

    pub fn key_parameter(&self) -> String {
        format!("/superheavy/{}/snowflake-key", self.0)
    }

    /// The Snowflake user, role and database of the deployment.
    pub fn snowflake(&self) -> String {
        format!(
            "SUPERHEAVY_{}",
            self.0.to_ascii_uppercase().replace('-', "_")
        )
    }

    pub fn warehouse(&self) -> String {
        format!("{}_XS", self.snowflake())
    }
}

impl std::str::FromStr for Deployment {
    type Err = String;
    fn from_str(name: &str) -> Result<Self, String> {
        Self::parse(name)
    }
}

/// The AWS region of a Snowflake region as `CURRENT_REGION()` reports it, such as
/// `AWS_US_EAST_1` for `us-east-1`; `None` for accounts on another cloud.
pub fn aws_region(snowflake_region: &str) -> Option<String> {
    let region = snowflake_region
        .rsplit('.')
        .next()?
        .strip_prefix("AWS_")?
        .to_ascii_lowercase()
        .replace('_', "-");
    (!region.is_empty()).then_some(region)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_follow_the_deployment() {
        let d = Deployment::parse("team-a").unwrap();
        assert_eq!(d.stack(), "superheavy-team-a");
        assert_eq!(d.key_parameter(), "/superheavy/team-a/snowflake-key");
        assert_eq!(d.snowflake(), "SUPERHEAVY_TEAM_A");
        assert_eq!(d.warehouse(), "SUPERHEAVY_TEAM_A_XS");
    }

    #[test]
    fn names_that_cannot_name_every_resource_are_refused() {
        for name in [
            "",
            "Trial",
            "1trial",
            "trial_1",
            "a-name-longer-than-twenty",
            "tri al",
        ] {
            assert!(Deployment::parse(name).is_err(), "{name}");
        }
    }

    #[test]
    fn snowflake_regions_map_to_aws_regions() {
        assert_eq!(aws_region("AWS_US_EAST_1").as_deref(), Some("us-east-1"));
        assert_eq!(
            aws_region("AWS_AP_NORTHEAST_2").as_deref(),
            Some("ap-northeast-2")
        );
        assert_eq!(
            aws_region("PUBLIC.AWS_EU_WEST_1").as_deref(),
            Some("eu-west-1")
        );
        assert_eq!(aws_region("AZURE_EASTUS2"), None);
        assert_eq!(aws_region("GCP_US_CENTRAL1"), None);
    }
}
