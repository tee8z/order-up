//! Typed forge identity: authorities, repositories, pull/merge-request references, and
//! controller-owned branch names.
//!
//! Order up used to re-parse pull request URLs and re-lowercase repository slugs at dozens
//! of call sites, through two independent canonicalizers and an empty-string "unknown forge"
//! sentinel. This module owns the single parse for each of those shapes: a URL becomes a
//! [`PrRef`] once at the boundary, and every downstream comparison is a plain `==` on the
//! resulting value. No consumer lowercases or case-folds a repository slug again.

use std::fmt;
use std::num::NonZeroU64;

/// Authority of the hosted GitHub forge.
pub const GITHUB_DOTCOM_AUTHORITY: &str = "github.com";

/// Prefix every canonical hosted-GitHub pull request URL starts with.
const GITHUB_PR_URL_PREFIX: &str = "https://github.com/";

/// Head branch prefix that marks a pull request as controller-owned.
pub const ORDER_UP_BRANCH_PREFIX: &str = "order-up/";

/// Returns `true` iff `part` is a usable owner or repository-name segment: non-empty and
/// built only from ASCII alphanumerics, `_`, `.` and `-`.
fn is_valid_path_segment(part: &str) -> bool {
    !part.is_empty()
        && part
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
}

/// Lowercase forge authority (`host` or `host:port`).
///
/// An authority must be non-empty and free of userinfo (`@`), URL delimiters (`/`, `?`, `#`),
/// ASCII controls (including NUL) and Unicode whitespace. Rejecting whitespace keeps the
/// identity stable when [`Forge::from_column`] trims stored text. Callers trim whole
/// URLs, configuration values and columns before parsing, never the authority inside a URL.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ForgeAuthority(String);

impl ForgeAuthority {
    /// Parses and lowercases `host[:port]`, returning `None` when it cannot name a forge.
    pub fn parse(raw: &str) -> Option<Self> {
        if raw.is_empty()
            || raw.contains(['@', '/', '?', '#'])
            || raw
                .chars()
                .any(|ch| ch.is_ascii_control() || ch.is_whitespace())
        {
            return None;
        }
        Some(Self(raw.to_ascii_lowercase()))
    }

    /// The hosted `github.com` authority.
    pub fn github_dotcom() -> Self {
        Self(GITHUB_DOTCOM_AUTHORITY.to_owned())
    }

    /// Lowercase `host[:port]` text.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Returns `true` iff this is the hosted `github.com` authority.
    pub fn is_github_dotcom(&self) -> bool {
        self.0 == GITHUB_DOTCOM_AUTHORITY
    }
}

impl fmt::Display for ForgeAuthority {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Lowercase `<owner>/<name>` repository path, normalized once at parse.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RepoPath(String);

impl RepoPath {
    /// Parses `<owner>/<name>`, lowercasing both segments. Rejects empty or extra segments
    /// and any byte outside `[A-Za-z0-9_.-]`. Does not trim; callers reading free-form
    /// configuration trim first.
    pub fn parse(raw: &str) -> Option<Self> {
        let (owner, name) = raw.split_once('/')?;
        Self::from_parts(owner, name)
    }

    /// Parses an already-split `owner` and `name` pair.
    pub fn from_parts(owner: &str, name: &str) -> Option<Self> {
        if !is_valid_path_segment(owner) || !is_valid_path_segment(name) {
            return None;
        }
        Some(Self(format!(
            "{}/{}",
            owner.to_ascii_lowercase(),
            name.to_ascii_lowercase()
        )))
    }

    /// Lowercase `<owner>/<name>` slug.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Owner (user or organization) segment.
    pub fn owner(&self) -> &str {
        self.0.split('/').next().unwrap_or("")
    }

    /// Repository name segment.
    pub fn name(&self) -> &str {
        self.0.split_once('/').map_or("", |(_, name)| name)
    }

    /// Returns `true` iff a segment is `.` or `..`, which forge APIs reject as a path
    /// traversal even though both are built from otherwise-valid bytes.
    pub fn has_dot_segment(&self) -> bool {
        self.0.split('/').any(|part| part == "." || part == "..")
    }
}

impl fmt::Display for RepoPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A repository on a specific forge: the pair that uniquely identifies a repository.
///
/// Two `ForgeRepo` values are equal when they name the same repository on the same forge.
/// Both halves are normalized at parse, so equality is plain `==` and never case-folding.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ForgeRepo {
    authority: ForgeAuthority,
    path: RepoPath,
}

impl ForgeRepo {
    /// Pairs an already-validated authority and repository path.
    pub fn new(authority: ForgeAuthority, path: RepoPath) -> Self {
        Self { authority, path }
    }

    /// Parses `authority` and `path` together.
    pub fn parse(authority: &str, path: &str) -> Option<Self> {
        Some(Self::new(
            ForgeAuthority::parse(authority)?,
            RepoPath::parse(path)?,
        ))
    }

    /// Forge authority this repository lives on.
    pub fn authority(&self) -> &ForgeAuthority {
        &self.authority
    }

    /// Lowercase `<owner>/<name>` path within the forge.
    pub fn path(&self) -> &RepoPath {
        &self.path
    }

    /// Classifies the hosting forge.
    pub fn forge(&self) -> Forge {
        Forge::from_authority(self.authority.clone())
    }
}

impl fmt::Display for ForgeRepo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.authority, self.path)
    }
}

/// The hosted GitHub forge (`github.com`), the only forge order up's GitHub adapter talks to.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GitHubForge {
    authority: ForgeAuthority,
}

impl GitHubForge {
    /// The hosted `github.com` forge.
    pub fn dotcom() -> Self {
        Self {
            authority: ForgeAuthority::github_dotcom(),
        }
    }

    /// Returns the GitHub forge for `authority`, or `None` when it is not `github.com`.
    pub fn from_authority(authority: ForgeAuthority) -> Option<Self> {
        authority.is_github_dotcom().then_some(Self { authority })
    }

    /// Forge authority (always `github.com`).
    pub fn authority(&self) -> &ForgeAuthority {
        &self.authority
    }
}

/// Any forge that is not hosted GitHub (GitHub Enterprise, GitLab, Gitea, ...), identified
/// by its authority alone because order up has no adapter-specific knowledge of it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GenericForge {
    authority: ForgeAuthority,
}

impl GenericForge {
    /// Returns a generic forge for `authority`, or `None` when it is hosted `github.com`.
    pub fn from_authority(authority: ForgeAuthority) -> Option<Self> {
        (!authority.is_github_dotcom()).then_some(Self { authority })
    }

    /// Forge authority.
    pub fn authority(&self) -> &ForgeAuthority {
        &self.authority
    }
}

/// Where a repository lives, replacing the empty-string "unknown forge" sentinel in Rust.
///
/// [`Forge::Local`] is the explicit "no trusted web forge" case: a local filesystem remote,
/// a `file://` URL, or a remote order up cannot resolve to a web authority. Callers that
/// require durable provenance match on it instead of testing an authority for emptiness.
/// The stored `forge_authority` column still spells `Local` as `''`; [`Forge::from_column`]
/// and [`Forge::to_column`] are the only places that know the sentinel.
#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Forge {
    /// No trusted web forge authority could be established.
    #[default]
    Local,
    /// Hosted GitHub.
    GitHub(GitHubForge),
    /// Some other forge, known only by its authority.
    Generic(GenericForge),
}

impl Forge {
    /// Classifies a validated authority.
    pub fn from_authority(authority: ForgeAuthority) -> Self {
        if authority.is_github_dotcom() {
            Self::GitHub(GitHubForge { authority })
        } else {
            Self::Generic(GenericForge { authority })
        }
    }

    /// Parses stored `forge_authority` column text, where `''` (or whitespace) means
    /// [`Forge::Local`]. Returns `None` when non-empty text is not a usable authority.
    pub fn from_column(raw: &str) -> Option<Self> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Some(Self::Local);
        }
        Some(Self::from_authority(ForgeAuthority::parse(trimmed)?))
    }

    /// Text stored in the `forge_authority` column: `''` for [`Forge::Local`].
    pub fn to_column(&self) -> &str {
        self.authority().map_or("", ForgeAuthority::as_str)
    }

    /// Forge authority, or `None` for [`Forge::Local`].
    pub fn authority(&self) -> Option<&ForgeAuthority> {
        match self {
            Self::Local => None,
            Self::GitHub(forge) => Some(forge.authority()),
            Self::Generic(forge) => Some(forge.authority()),
        }
    }

    /// Returns `true` iff this forge establishes a trusted authority for PR/MR provenance.
    pub fn is_trusted(&self) -> bool {
        !matches!(self, Self::Local)
    }

    /// Resolves the trusted forge behind a configured Git remote (`https://`, `http://`,
    /// `ssh://`, or SCP-style `user@host:owner/repo.git`).
    ///
    /// Returns [`Forge::Local`] for local filesystem paths, `file://` URLs, non-default SSH
    /// ports, and unparseable remotes, so callers fail closed and require durable run
    /// provenance instead of trusting a PR URL.
    pub fn from_git_remote(raw: &str) -> Self {
        match Self::web_authority_from_git_remote(raw) {
            Some(authority) => Self::from_authority(authority),
            None => Self::Local,
        }
    }

    /// Extracts the web authority a Git remote implies, if any.
    fn web_authority_from_git_remote(raw: &str) -> Option<ForgeAuthority> {
        if raw.contains('\0') {
            return None;
        }
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return None;
        }
        if let Some(rest) = trimmed
            .strip_prefix("https://")
            .or_else(|| trimmed.strip_prefix("http://"))
        {
            let before_qf = rest.split(['?', '#']).next()?;
            let (authority, _path) = before_qf.split_once('/')?;
            return ForgeAuthority::parse(strip_userinfo(authority));
        }
        if let Some(rest) = trimmed.strip_prefix("ssh://") {
            let before_qf = rest.split(['?', '#']).next()?;
            let (authority, _path) = before_qf.split_once('/')?;
            return ssh_authority(authority);
        }
        if trimmed.contains("://") || trimmed.starts_with('/') || trimmed.starts_with('.') {
            return None;
        }
        if let Some((lhs, path)) = trimmed.split_once(':') {
            if !lhs.is_empty() && !lhs.contains('/') && !path.is_empty() {
                return ssh_authority(lhs);
            }
        }
        None
    }
}

/// Drops any `user[:password]@` prefix from a URL authority.
fn strip_userinfo(authority: &str) -> &str {
    authority.rsplit_once('@').map_or(authority, |(_, h)| h)
}

/// Resolves the web authority behind an SSH remote authority. Only the default SSH port
/// `:22` may be stripped: a custom SSH port says nothing about the forge's web port, so
/// order up fails closed rather than guessing.
fn ssh_authority(authority: &str) -> Option<ForgeAuthority> {
    let host = strip_userinfo(authority);
    if host.contains(':') {
        let stripped = host.strip_suffix(":22")?;
        if stripped.is_empty() || stripped.contains(':') {
            return None;
        }
        return ForgeAuthority::parse(stripped);
    }
    ForgeAuthority::parse(host)
}

/// Which forge route spelled a pull or merge request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PrRoute {
    /// GitHub-style `/pull/<n>` (also accepted as `/pulls/<n>`).
    Pull,
    /// GitLab-style `/-/merge_requests/<n>`.
    MergeRequest,
}

impl PrRoute {
    /// Stable key used inside [`PrRef::identity_key`] (`pull` or `mr`).
    pub fn as_key(self) -> &'static str {
        match self {
            Self::Pull => "pull",
            Self::MergeRequest => "mr",
        }
    }

    /// Canonical URL path spelling (`pull` or `-/merge_requests`).
    pub fn as_url_segment(self) -> &'static str {
        match self {
            Self::Pull => "pull",
            Self::MergeRequest => "-/merge_requests",
        }
    }
}

/// Validates a positive decimal without leading zeros. Delivery keys retain the digits
/// verbatim, while only a numeric [`PrRef`] requires them to fit in a `u64`.
fn pr_number_digits(raw: &str) -> Option<&str> {
    (!raw.is_empty() && !raw.starts_with('0') && raw.bytes().all(|b| b.is_ascii_digit()))
        .then_some(raw)
}

/// The exact GitHub spelling shared by delivery keys and numeric references.
/// Keep the validated decimal text until the caller needs a bounded number.
pub(crate) struct GitHubPrParts<'a> {
    path: RepoPath,
    digits: &'a str,
}

impl<'a> GitHubPrParts<'a> {
    pub(crate) fn parse(raw: &'a str) -> Option<Self> {
        let rest = raw.strip_prefix(GITHUB_PR_URL_PREFIX)?;
        let (path, digits) = rest.rsplit_once("/pull/")?;
        Some(Self {
            path: RepoPath::parse(path)?,
            digits: pr_number_digits(digits)?,
        })
    }

    pub(crate) fn canonical_url(&self) -> String {
        format!("{GITHUB_PR_URL_PREFIX}{}/pull/{}", self.path, self.digits)
    }

    fn into_pr_ref(self) -> Result<PrRef, GitHubPrParseError> {
        let number = self
            .digits
            .parse()
            .map_err(|_| GitHubPrParseError::NumberOverflow)?;
        Ok(PrRef {
            repo: ForgeRepo::new(ForgeAuthority::github_dotcom(), self.path),
            number,
            route: PrRoute::Pull,
        })
    }
}

/// Why a GitHub web URL could not be used as a numeric pull request reference.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum GitHubPrParseError {
    #[error("Expected a GitHub pull request URL")]
    InvalidUrl,
    #[error("Invalid pull request number")]
    NumberOverflow,
}

/// Lexical evidence only. Even a parsed URL may fail authority or number checks.
pub enum PrUrlObservation<'a> {
    Blank,
    Invalid,
    Parsed(WebPrParts<'a>),
}

impl<'a> PrUrlObservation<'a> {
    /// Match the web candidate query's outer trim, including vertical tab.
    pub fn parse(raw: Option<&'a str>) -> Self {
        let trimmed = raw
            .unwrap_or_default()
            .trim_matches([' ', '\t', '\n', '\x0b', '\x0c', '\r']);
        if trimmed.is_empty() {
            return Self::Blank;
        }
        let Some(parts) = WebPrParts::parse(trimmed) else {
            return Self::Invalid;
        };
        // Delimiters were split off by the parser. Keep internal non-ASCII
        // whitespace observable without treating the host as a ForgeAuthority.
        if parts
            .host
            .bytes()
            .any(|b| b.is_ascii_control() || matches!(b, b' ' | b'@'))
        {
            return Self::Invalid;
        }
        Self::Parsed(parts)
    }
}

/// Web URL spelling before authority validation and numeric conversion.
pub struct WebPrParts<'a> {
    host: &'a str,
    path: RepoPath,
    route: PrRoute,
    digits: &'a str,
}

impl<'a> WebPrParts<'a> {
    pub fn observed_authority(&self) -> String {
        self.host.to_ascii_lowercase()
    }

    pub fn repository(&self) -> &RepoPath {
        &self.path
    }

    pub fn route(&self) -> PrRoute {
        self.route
    }

    pub fn number_digits(&self) -> &'a str {
        self.digits
    }

    fn parse(trimmed: &'a str) -> Option<Self> {
        if trimmed.contains('\0') {
            return None;
        }
        let without_scheme = trimmed
            .strip_prefix("https://")
            .or_else(|| trimmed.strip_prefix("http://"))?;
        let before_qf = without_scheme.split(['?', '#']).next()?;
        let (host, path) = before_qf.split_once('/')?;
        if host.is_empty() {
            return None;
        }
        let mut segs = path.split('/');
        let path = RepoPath::from_parts(segs.next()?, segs.next()?)?;
        let route = match segs.next()? {
            "pull" | "pulls" => PrRoute::Pull,
            "-" if segs.next()? == "merge_requests" => PrRoute::MergeRequest,
            _ => return None,
        };
        Some(Self {
            host,
            path,
            route,
            digits: pr_number_digits(segs.next()?)?,
        })
    }
}

/// A pull or merge request, parsed once from its web URL.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PrRef {
    repo: ForgeRepo,
    number: NonZeroU64,
    route: PrRoute,
}

impl PrRef {
    /// Pairs an already-validated repository with a positive pull or merge request number,
    /// returning `None` when `number` is `0`.
    pub fn new(repo: ForgeRepo, number: u64, route: PrRoute) -> Option<Self> {
        Some(Self {
            repo,
            number: NonZeroU64::new(number)?,
            route,
        })
    }

    /// Parses any forge PR/MR URL: `https://`/`http://`, any forge authority, a `/pull/<n>`,
    /// `/pulls/<n>` or `/-/merge_requests/<n>` route, an optional trailing slash, and an
    /// optional query string or fragment. Surrounding whitespace is trimmed.
    ///
    /// Rejects embedded NULs, userinfo (`@`), empty or malformed authorities, non-PR routes,
    /// zero and zero-prefixed numbers, and numbers that do not fit in a `u64`.
    pub fn parse(raw: &str) -> Option<Self> {
        let parts = WebPrParts::parse(raw.trim())?;
        let authority = ForgeAuthority::parse(parts.host)?;
        let repo = ForgeRepo::new(authority, parts.path);
        Self::new(repo, parts.digits.parse().ok()?, parts.route)
    }

    /// Parses the canonical delivery-ledger spelling for numbers that fit in a `u64`
    /// `https://github.com/<owner>/<repo>/pull/<n>`: no surrounding whitespace, no
    /// `http://`, no other forge, no `/pulls/` alias, no `/-/merge_requests/` route, no
    /// trailing slash, and no query or fragment. Owner and repository name may be in any case.
    pub fn parse_github_canonical(raw: &str) -> Option<Self> {
        GitHubPrParts::parse(raw)?.into_pr_ref().ok()
    }

    /// Parses the GitHub web URL spelling the GitHub adapter accepts:
    /// [`PrRef::parse_github_canonical`] plus an optional trailing slash, and without a `.`
    /// or `..` repository path segment.
    pub fn parse_github_pr(raw: &str) -> Option<Self> {
        Self::try_parse_github_pr(raw).ok()
    }

    /// Like [`Self::parse_github_pr`], distinguishing overflow only after the entire
    /// URL, including the adapter's repository restrictions, has been validated.
    pub fn try_parse_github_pr(raw: &str) -> Result<Self, GitHubPrParseError> {
        GitHubPrParts::parse(raw.strip_suffix('/').unwrap_or(raw))
            .filter(|parts| !parts.path.has_dot_segment())
            .ok_or(GitHubPrParseError::InvalidUrl)?
            .into_pr_ref()
    }

    /// Repository this pull request belongs to.
    pub fn repo(&self) -> &ForgeRepo {
        &self.repo
    }

    /// Pull or merge request number (always `>= 1`).
    pub fn number(&self) -> u64 {
        self.number.get()
    }

    /// Route spelling the URL used.
    pub fn route(&self) -> PrRoute {
        self.route
    }

    /// Canonical web URL: `https://<authority>/<owner>/<repo>/<route>/<n>`.
    ///
    /// For a `github.com` pull request this is byte-for-byte the delivery ledger's
    /// historical canonical spelling.
    pub fn canonical_url(&self) -> String {
        format!(
            "https://{}/{}/{}/{}",
            self.repo.authority(),
            self.repo.path(),
            self.route.as_url_segment(),
            self.number
        )
    }

    /// Scheme- and route-spelling-independent identity key
    /// (`<authority>/<owner>/<repo>/<pull|mr>/<n>`) used to deduplicate PR/MR evidence.
    pub fn identity_key(&self) -> String {
        format!("{}/{}/{}", self.repo, self.route.as_key(), self.number)
    }
}

impl fmt::Display for PrRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.canonical_url())
    }
}

/// A git branch name, with the controller-ownership rule in one place.
///
/// Branch names are case-sensitive and order up never rewrites one it did not create, so
/// this newtype normalizes nothing; it exists so `order-up/` appears exactly once.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BranchRef(String);

impl BranchRef {
    /// Wraps an existing branch name verbatim.
    pub fn new(name: impl Into<String>) -> Self {
        Self(name.into())
    }

    /// Branch order up pushes a run's draft to: `order-up/<identifier>-<run-id-prefix>`.
    pub fn for_run(identifier: &str, run_id: &str) -> Self {
        Self(format!(
            "{ORDER_UP_BRANCH_PREFIX}{}-{}",
            identifier.to_ascii_lowercase(),
            short_run_id(run_id)
        ))
    }

    /// Branch Ghost Kitchen assigns to a personal-assistant run, whose identifier differs
    /// from the run label: `order-up/pa-<run-id-prefix>-<run-id-prefix>`.
    pub fn for_personal_assistant(run_id: &str) -> Self {
        let short = short_run_id(run_id);
        Self(format!("{ORDER_UP_BRANCH_PREFIX}pa-{short}-{short}"))
    }

    /// Branch name.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Unwraps the branch name.
    pub fn into_string(self) -> String {
        self.0
    }

    /// Returns `true` iff this branch is controller-owned: the `order-up/` prefix followed
    /// by a non-empty remainder.
    pub fn is_order_up_owned(&self) -> bool {
        self.0
            .strip_prefix(ORDER_UP_BRANCH_PREFIX)
            .is_some_and(|rest| !rest.is_empty())
    }
}

impl fmt::Display for BranchRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Returns the leading (at most) 8 bytes of `run_id` without splitting a UTF-8 character.
fn short_run_id(run_id: &str) -> &str {
    let mut end = run_id.len().min(8);
    while end > 0 && !run_id.is_char_boundary(end) {
        end -= 1;
    }
    &run_id[..end]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn host_of(raw: &str) -> Option<String> {
        ForgeAuthority::parse(raw).map(|a| a.as_str().to_owned())
    }

    fn auth_of(remote: &str) -> Option<String> {
        let forge = Forge::from_git_remote(remote);
        forge.authority().map(|a| a.as_str().to_owned())
    }

    fn repo_of(url: &str) -> Option<String> {
        let pr = PrRef::parse(url)?;
        Some(pr.repo().path().as_str().to_owned())
    }

    #[test]
    fn forge_authority_normalizes_and_rejects() {
        assert_eq!(host_of("GitHub.Com").as_deref(), Some("github.com"));
        assert_eq!(
            host_of("GitLab.Example.com:8443").as_deref(),
            Some("gitlab.example.com:8443")
        );
        // ASCII lowercasing leaves non-ASCII hosts alone but still accepts them.
        assert_eq!(host_of("FORGE.ÉX.com").as_deref(), Some("forge.Éx.com"));
        for raw in [
            "",
            " github.com",
            "github.com ",
            "user@github.com",
            "github.com/acme",
            "forge.test?query=1",
            "forge.test#frag",
            "?",
            "#",
            "git hub.com",
            "github.com\n",
            "github.com\u{0}",
        ] {
            assert!(host_of(raw).is_none(), "accepted {raw:?}");
        }
        assert!(ForgeAuthority::github_dotcom().is_github_dotcom());
        let round_trip = host_of("github.com").and_then(|a| host_of(&a));
        assert_eq!(round_trip.as_deref(), Some("github.com"));
    }

    #[test]
    fn forge_authority_rejects_unicode_whitespace_even_at_the_edges() {
        for raw in [
            "\u{a0}forge.test",
            "github.com\u{3000}",
            "for\u{2003}ge.test",
            "\u{a0}",
        ] {
            assert!(ForgeAuthority::parse(raw).is_none(), "accepted {raw:?}");
            let url = format!("https://{raw}/acme/repo/pull/7");
            assert!(PrRef::parse(&url).is_none(), "accepted {url:?}");
        }
        assert!(Forge::from_column("for\u{2003}ge.test").is_none());
    }

    #[test]
    fn unicode_padding_around_columns_and_urls_preserves_forge_identity() {
        assert_eq!(Forge::from_column("\u{a0}\u{3000}"), Some(Forge::Local));
        assert_eq!(
            Forge::from_column("\u{a0}GitHub.com\u{3000}"),
            Some(Forge::GitHub(GitHubForge::dotcom()))
        );
        let pr = PrRef::parse("\u{a0}https://FORGE.ÉX.com:8443/acme/repo/pull/7\u{3000}").unwrap();
        let forge = pr.repo().forge();
        assert_eq!(forge.to_column(), "forge.Éx.com:8443");
        assert_eq!(Forge::from_column(forge.to_column()), Some(forge));
        assert_eq!(PrRef::parse(&pr.canonical_url()), Some(pr));
    }

    #[test]
    fn repo_path_normalizes_round_trips_and_rejects() {
        let path = RepoPath::parse("Acme/Alpha.Beta-1_2").unwrap();
        assert_eq!(path.as_str(), "acme/alpha.beta-1_2");
        assert_eq!(path.owner(), "acme");
        assert_eq!(path.name(), "alpha.beta-1_2");
        assert_eq!(path.to_string(), "acme/alpha.beta-1_2");
        assert_eq!(RepoPath::parse(path.as_str()).as_ref(), Some(&path));
        let parts = RepoPath::from_parts("ACME", "ALPHA");
        assert_eq!(parts, RepoPath::parse("acme/alpha"));
        for raw in [
            "",
            "acme",
            "acme/",
            "/alpha",
            "acme/alpha/extra",
            " acme/alpha",
            "acme/alpha ",
            "acme/al pha",
            "acme/alpha\u{0}",
            "acmé/alpha",
        ] {
            assert!(RepoPath::parse(raw).is_none(), "accepted {raw:?}");
        }
        let dotted = RepoPath::parse("acme/..").unwrap();
        assert!(dotted.has_dot_segment());
        assert!(!path.has_dot_segment());
    }

    #[test]
    fn forge_repo_pairs_authority_and_path() {
        let repo = ForgeRepo::parse("GitHub.com", "Acme/Alpha").unwrap();
        assert_eq!(repo.to_string(), "github.com/acme/alpha");
        assert_eq!(repo.authority().as_str(), "github.com");
        assert_eq!(repo.path().as_str(), "acme/alpha");
        assert!(matches!(repo.forge(), Forge::GitHub(_)));
        let same = ForgeRepo::parse("github.com", "acme/alpha");
        assert_eq!(same.as_ref(), Some(&repo));
        let elsewhere = ForgeRepo::parse("ghe.example.com", "acme/alpha");
        assert_ne!(elsewhere.as_ref(), Some(&repo));
        assert!(ForgeRepo::parse("github.com", "acme").is_none());
        assert!(ForgeRepo::parse("", "acme/alpha").is_none());
        assert!(ForgeRepo::parse("forge.test?query=1", "acme/alpha").is_none());
        assert!(ForgeRepo::parse("forge.test#frag", "acme/alpha").is_none());
    }

    #[test]
    fn forge_round_trips_the_stored_sentinel() {
        assert_eq!(Forge::from_column(""), Some(Forge::Local));
        assert_eq!(Forge::from_column("   "), Some(Forge::Local));
        assert_eq!(Forge::default(), Forge::Local);
        assert_eq!(Forge::Local.to_column(), "");
        assert!(!Forge::Local.is_trusted());
        assert!(Forge::Local.authority().is_none());

        let github = Forge::from_column(" GitHub.com ").unwrap();
        assert!(matches!(github, Forge::GitHub(_)));
        assert_eq!(github.to_column(), "github.com");
        assert!(github.is_trusted());

        let other = Forge::from_column("GitLab.Example.com:8443").unwrap();
        assert!(matches!(other, Forge::Generic(_)));
        assert_eq!(other.to_column(), "gitlab.example.com:8443");
        let reread = Forge::from_column(other.to_column());
        assert_eq!(reread.as_ref(), Some(&other));

        assert!(Forge::from_column("user@github.com").is_none());
        assert!(Forge::from_column("git hub.com").is_none());
        assert!(Forge::from_column("forge.test?query=1").is_none());
        assert!(Forge::from_column("forge.test#frag").is_none());

        let dotcom = ForgeAuthority::github_dotcom();
        let hosted = GitHubForge::from_authority(dotcom.clone());
        assert_eq!(hosted, Some(GitHubForge::dotcom()));
        assert!(GenericForge::from_authority(dotcom).is_none());
        let ghe = ForgeAuthority::parse("ghe.example.com").unwrap();
        assert!(GitHubForge::from_authority(ghe.clone()).is_none());
        let generic = GenericForge::from_authority(ghe.clone()).unwrap();
        assert_eq!(generic.authority(), &ghe);
    }

    #[test]
    fn forge_resolves_git_remotes() {
        let https = "https://gitlab.example.com/acme/beta.git";
        assert_eq!(auth_of(https).as_deref(), Some("gitlab.example.com"));
        let userinfo = "https://token@forge.example.com:8443/acme/beta.git";
        assert_eq!(auth_of(userinfo).as_deref(), Some("forge.example.com:8443"));
        let scp = "git@codeberg.example.org:acme/beta.git";
        assert_eq!(auth_of(scp).as_deref(), Some("codeberg.example.org"));
        let ssh = "ssh://git@gitlab.example.com:22/acme/beta.git";
        assert_eq!(auth_of(ssh).as_deref(), Some("gitlab.example.com"));
        for remote in [
            "",
            "   ",
            "/srv/git/acme-beta.git",
            "./relative/repo.git",
            "file:///srv/git/acme-beta.git",
            "ssh://git@gitlab.example.com:2222/a/b.git",
            "https://\u{a0}github.com/a/b.git",
            "https://github.com/a/b.git\u{0}",
        ] {
            let forge = Forge::from_git_remote(remote);
            assert_eq!(forge, Forge::Local, "trusted {remote:?}");
        }
        let hosted = Forge::from_git_remote("https://github.com/a/b.git");
        assert!(matches!(hosted, Forge::GitHub(_)));
    }

    #[test]
    fn pr_ref_parses_every_accepted_forge_spelling() {
        let raw = "https://github.com/Acme/Alpha/pull/42";
        let pr = PrRef::parse(raw).unwrap();
        assert_eq!(pr.repo().path().as_str(), "acme/alpha");
        assert_eq!(pr.repo().authority().as_str(), "github.com");
        assert_eq!(pr.number(), 42);
        assert_eq!(pr.route(), PrRoute::Pull);
        assert_eq!(pr.canonical_url(), "https://github.com/acme/alpha/pull/42");
        assert_eq!(pr.identity_key(), "github.com/acme/alpha/pull/42");
        assert_eq!(pr.to_string(), pr.canonical_url());
        // Round-trip: the canonical URL parses back to an identical value.
        assert_eq!(PrRef::parse(&pr.canonical_url()).as_ref(), Some(&pr));

        for alias in [
            "  https://github.com/acme/alpha/pull/42  ",
            "http://github.com/acme/alpha/pull/42",
            "https://github.com/acme/alpha/pull/42/",
            "https://github.com/acme/alpha/pull/42?tab=files",
            "https://github.com/acme/alpha/pull/42#files",
            "https://github.com/acme/alpha/pulls/42",
        ] {
            assert_eq!(PrRef::parse(alias).as_ref(), Some(&pr), "{alias:?}");
        }

        let raw_mr = "https://GitLab.Example.com:8443/Acme/Beta/-/merge_requests/9";
        let mr = PrRef::parse(raw_mr).unwrap();
        assert_eq!(mr.repo().authority().as_str(), "gitlab.example.com:8443");
        assert_eq!(mr.route(), PrRoute::MergeRequest);
        assert_eq!(
            mr.canonical_url(),
            "https://gitlab.example.com:8443/acme/beta/-/merge_requests/9"
        );
        assert_eq!(mr.identity_key(), "gitlab.example.com:8443/acme/beta/mr/9");
        assert_eq!(PrRef::parse(&mr.canonical_url()).as_ref(), Some(&mr));

        // A repository literally named `pulls` stays addressable on both routes.
        let named = "https://github.com/acme/pulls/pull/42";
        assert_eq!(repo_of(named).as_deref(), Some("acme/pulls"));
        let named_mr = "https://gitlab.example.com/acme/pulls/-/merge_requests/9";
        assert_eq!(repo_of(named_mr).as_deref(), Some("acme/pulls"));
    }

    #[test]
    fn observations_distinguish_blank_invalid_and_untrusted_web_spelling() {
        for raw in [None, Some(""), Some(" \t\n\x0b\x0c\r")] {
            assert!(matches!(
                PrUrlObservation::parse(raw),
                PrUrlObservation::Blank
            ));
        }
        for raw in [
            "\u{a0}",
            "\u{a0}https://host/a/b/pull/1",
            "https://user@host/a/b/pull/1",
            "https://ho st/a/b/pull/1",
            "https://ho\x01st/a/b/pull/1",
            "https://ho\x7fst/a/b/pull/1",
            "https://host/a/b/pull/1/files#x\0y",
            "https://host/a/b/pull/0",
            "https://host/a/b/pull/01",
        ] {
            assert!(matches!(
                PrUrlObservation::parse(Some(raw)),
                PrUrlObservation::Invalid
            ));
        }
        let raw =
            "\x0bhttps://Git\u{a0}Lab:8443/A/B/-/merge_requests/18446744073709551616/files?x\r";
        let PrUrlObservation::Parsed(parts) = PrUrlObservation::parse(Some(raw)) else {
            panic!("expected lexical evidence");
        };
        assert_eq!(parts.observed_authority(), "git\u{a0}lab:8443");
        assert_eq!(parts.repository().as_str(), "a/b");
        assert_eq!(parts.route(), PrRoute::MergeRequest);
        assert_eq!(parts.number_digits(), "18446744073709551616");
        assert!(PrRef::parse(raw).is_none());
    }

    #[test]
    fn web_pr_parts_preserve_host_and_decimal_before_pr_ref_validation() {
        let overflow = "http://GitHub.com/Acme/Alpha/pulls/18446744073709551616/files?x#y";
        let parts = WebPrParts::parse(overflow).unwrap();
        assert_eq!(parts.host, "GitHub.com");
        assert_eq!(parts.path.as_str(), "acme/alpha");
        assert_eq!(parts.route, PrRoute::Pull);
        assert_eq!(parts.digits, "18446744073709551616");
        assert!(PrRef::parse(overflow).is_none());

        let nbsp = "https://git\u{a0}hub.com/acme/alpha/-/merge_requests/4#note";
        let parts = WebPrParts::parse(nbsp).unwrap();
        assert_eq!(parts.host, "git\u{a0}hub.com");
        assert_eq!(parts.route, PrRoute::MergeRequest);
        assert_eq!(parts.digits, "4");
        assert!(PrRef::parse(nbsp).is_none());
    }

    #[test]
    fn web_pr_parts_respect_caller_trimming_and_reject_nul_even_in_suffixes() {
        // Match the web scorer's SQLite trim set, including vertical tab.
        let padding = [' ', '\t', '\n', '\u{b}', '\u{c}', '\r'];
        let padded = "\u{b}https://github.com/acme/alpha/pull/1\u{b}";
        let parts = WebPrParts::parse(padded.trim_matches(padding)).unwrap();
        assert_eq!(parts.digits, "1");
        assert_eq!(PrRef::parse(padded).unwrap().number(), 1);

        for raw in [
            "\u{a0}https://github.com/acme/alpha/pull/1",
            "https://github.com/acme/alpha/pull/1\u{2003}",
        ] {
            assert!(WebPrParts::parse(raw.trim_matches(padding)).is_none());
            assert_eq!(PrRef::parse(raw).unwrap().number(), 1);
        }
        let raw = "https://github.com/acme/alpha/pull/1?x\0";
        assert!(WebPrParts::parse(raw).is_none());
        assert!(PrRef::parse(raw).is_none());
    }

    #[test]
    fn pr_ref_rejects_malformed_urls() {
        for raw in [
            "",
            "not-a-url",
            "github.com/acme/alpha/pull/1",
            "ftp://github.com/acme/alpha/pull/1",
            "https://github.com/acme/alpha/issues/42",
            "https://evil.example?x=/acme/beta/pull/1",
            "https://evil.example#/acme/beta/pull/1",
            "https://evil.example/?x=/acme/beta/pull/1",
            "https:///acme/beta/pull/1",
            "https://github.com/acme/beta/pull/1\u{0}x",
            "https://github.com@evil.example/acme/beta/pull/1",
            "https://github.com/acme/alpha/pull/0",
            "https://github.com/acme/alpha/pull/007",
            "https://github.com/acme/alpha/pull/",
            "https://github.com/acme/alpha/pull/4x",
            "https://github.com/acme/alpha/pull/99999999999999999999999",
            "https://github.com/ACMÉ/alpha/pull/1",
            "https://gitlab.example.com/acme/beta/-/issues/9",
            "https://gitlab.example.com/acme/beta/-/merge_requests/",
        ] {
            assert!(PrRef::parse(raw).is_none(), "accepted {raw:?}");
        }
    }

    #[test]
    fn github_pr_errors_preserve_the_optional_parser_contract() {
        use GitHubPrParseError::{InvalidUrl, NumberOverflow};

        let url = "https://github.com/Acme/Repo/pull/18446744073709551615/";
        let pr = PrRef::try_parse_github_pr(url).unwrap();
        assert_eq!(pr.number(), u64::MAX);
        assert_eq!(pr.repo().path().as_str(), "acme/repo");
        assert_eq!(pr.route(), PrRoute::Pull);
        assert_eq!(PrRef::parse(&pr.canonical_url()), Some(pr.clone()));
        assert_eq!(PrRef::parse_github_pr(url), Some(pr));

        for (suffix, error) in [
            ("o/r/pull/18446744073709551616/", NumberOverflow),
            ("../r/pull/18446744073709551616", InvalidUrl),
            ("o/r/pull/18446744073709551616/files", InvalidUrl),
            ("o/r/pull/0", InvalidUrl),
            ("o/r/pull/01", InvalidUrl),
            ("o/r/pull/١", InvalidUrl),
        ] {
            let raw = format!("https://github.com/{suffix}");
            assert_eq!(PrRef::try_parse_github_pr(&raw), Err(error), "{raw}");
            assert_eq!(PrRef::parse_github_pr(&raw), None, "{raw}");
        }
    }

    #[test]
    fn github_spellings_are_narrower_than_the_forge_parser() {
        let canonical = "https://github.com/acme/alpha/pull/42";
        assert!(PrRef::parse_github_canonical(canonical).is_some());
        assert!(PrRef::parse_github_pr(canonical).is_some());
        let mixed = PrRef::parse_github_canonical("https://github.com/Acme/A/pull/4");
        assert_eq!(
            mixed.map(|pr| pr.canonical_url()),
            Some("https://github.com/acme/a/pull/4".to_owned())
        );

        // A trailing slash is adapter-legal but never the ledger spelling.
        let trailing = "https://github.com/acme/alpha/pull/42/";
        assert!(PrRef::parse(trailing).is_some());
        assert!(PrRef::parse_github_pr(trailing).is_some());
        assert!(PrRef::parse_github_canonical(trailing).is_none());

        for raw in [
            "  https://github.com/acme/alpha/pull/42",
            "http://github.com/acme/alpha/pull/42",
            "https://GitHub.com/acme/alpha/pull/42",
            "https://gitlab.com/acme/alpha/pull/42",
            "https://github.com/acme/alpha/pulls/42",
            "https://github.com/acme/alpha/-/merge_requests/42",
            "https://github.com/acme/alpha/-/merge_requests/42/",
            "https://github.com/acme/alpha/pull/42?tab=files",
            "https://github.com/acme/alpha/pull/42#files",
            "https://github.com/acme/alpha/pull/42//",
        ] {
            assert!(PrRef::parse_github_canonical(raw).is_none(), "{raw:?}");
            assert!(PrRef::parse_github_pr(raw).is_none(), "{raw:?}");
        }

        // Direct construction rejects zero so every `PrRef` round-trips through `parse`.
        let repo = ForgeRepo::parse("github.com", "acme/alpha").unwrap();
        assert!(PrRef::new(repo.clone(), 0, PrRoute::Pull).is_none());
        let mr_zero = PrRef::new(repo.clone(), 0, PrRoute::MergeRequest);
        assert!(mr_zero.is_none());
        let pr = PrRef::new(repo, 42, PrRoute::Pull).unwrap();
        assert_eq!(pr.number(), 42);
        assert_eq!(PrRef::parse(&pr.canonical_url()).as_ref(), Some(&pr));

        // `.`/`..` segments: accepted by the forge and ledger parsers, refused by the
        // adapter spelling because the GitHub REST API treats them as traversal.
        let dotted = "https://github.com/operator/../pull/1";
        assert!(PrRef::parse(dotted).is_some());
        assert!(PrRef::parse_github_canonical(dotted).is_some());
        assert!(PrRef::parse_github_pr(dotted).is_none());
    }

    #[test]
    fn direct_construction_and_column_parsing_round_trip_pr_ref() {
        // Authorities with `?` or `#` are rejected across all construction entry points.
        for bad in [
            "forge.test?q=1",
            "forge.test#frag",
            "forge.test:8443?q=1",
            "forge.test:8443#x",
        ] {
            assert!(ForgeAuthority::parse(bad).is_none(), "accepted {bad:?}");
            let repo = ForgeRepo::parse(bad, "acme/repo");
            assert!(repo.is_none(), "repo {bad:?}");
            assert!(Forge::from_column(bad).is_none(), "column {bad:?}");
        }

        // Colon-free bad authorities remain in the SCP host position and fail closed.
        for bad in ["forge.test?q=1", "forge.test#frag"] {
            let scp = format!("git@{bad}:acme/repo.git");
            let forge = Forge::from_git_remote(&scp);
            assert_eq!(forge, Forge::Local, "scp {bad:?}");
        }

        // SCP-like syntax has no port: the first colon separates host from path, so
        // `?`/`#` after the colon belong to the path and the host resolves to `forge.test`.
        for scp in [
            "git@forge.test:8443?q=1:acme/repo.git",
            "git@forge.test:8443#x:acme/repo.git",
        ] {
            let forge = Forge::from_git_remote(scp);
            assert_ne!(forge, Forge::Local, "scp {scp:?}");
            assert_eq!(
                forge.authority().map(ForgeAuthority::as_str),
                Some("forge.test"),
                "scp {scp:?}"
            );
        }

        // Direct construction round-trips through `canonical_url` -> `PrRef::parse`.
        for (authority, route) in [
            ("GitHub.com", PrRoute::Pull),
            ("GitLab.Example.com:8443", PrRoute::MergeRequest),
        ] {
            let repo = ForgeRepo::parse(authority, "Acme/Repo").unwrap();
            let pr = PrRef::new(repo, 42, route).unwrap();
            assert_eq!(PrRef::parse(&pr.canonical_url()).as_ref(), Some(&pr));
        }

        // Column parsing round-trips through `to_column` and builds a round-tripping `PrRef`.
        for (column, route) in [
            (" GitHub.com ", PrRoute::Pull),
            (" GitLab.Example.com:8443 ", PrRoute::MergeRequest),
        ] {
            let forge = Forge::from_column(column).unwrap();
            let reread = Forge::from_column(forge.to_column());
            assert_eq!(reread.as_ref(), Some(&forge));
            let auth = forge.authority().unwrap().clone();
            let path = RepoPath::parse("Acme/Repo").unwrap();
            let pr = PrRef::new(ForgeRepo::new(auth, path), 7, route).unwrap();
            assert_eq!(PrRef::parse(&pr.canonical_url()).as_ref(), Some(&pr));
        }
    }

    #[test]
    fn branch_ref_knows_controller_ownership() {
        let branch = BranchRef::for_run("OUOSS-3", "0123456789abcdef");
        assert_eq!(branch.as_str(), "order-up/ouoss-3-01234567");
        assert_eq!(branch.to_string(), "order-up/ouoss-3-01234567");
        assert!(branch.is_order_up_owned());
        assert_eq!(branch.clone().into_string(), branch.as_str());
        assert_eq!(BranchRef::for_run("x", "abc").as_str(), "order-up/x-abc");
        let pa = BranchRef::for_personal_assistant("0123456789abcdef");
        assert_eq!(pa.as_str(), "order-up/pa-01234567-01234567");
        assert!(BranchRef::new("order-up/anything").is_order_up_owned());
        for name in ["", "order-up/", "main", "feature/order-up/x"] {
            let other = BranchRef::new(name);
            assert!(!other.is_order_up_owned(), "owned {name:?}");
        }
        // A multi-byte run id truncates on a character boundary, never mid-character.
        let multibyte = BranchRef::for_run("x", "aéééé");
        assert_eq!(multibyte.as_str(), "order-up/x-aééé");
        let exact = BranchRef::for_run("x", "ééééé");
        assert_eq!(exact.as_str(), "order-up/x-éééé");
    }
}
