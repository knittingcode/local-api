# Public migration audit

The local pre-migration worktrees and commits reachable from local refs and
HEAD were reviewed. Remote-only refs, GitHub logs, artifact storage and
existing release assets require a GitHub-side check.

| Repository | Baseline | Reachable commits |
| --- | --- | ---: |
| Engine | `c4393fa` | 5 |
| SDK | `5078e5c` | 2 |
| Thunderbird plugin | `cf716ca` | 8 |

A local pattern scan covered every tracked file, each distinct historical
blob at each tracked path, and complete commit records. The scan checked for
common provider tokens, private keys, literal credentials, URL credentials,
mail addresses and private network indicators. Results included locations
only. Gitleaks and TruffleHog were unavailable. URLs, workflow secret
references, fixture domains, and generated Thunderbird archive contents were
reviewed. Generated native artifacts use portable runtime and credential
file paths. Historical bridge examples and test fixtures use synthetic data.
The audit excluded the live installation, mailbox and private user config.

The scan found no actual credentials or private keys. No real mail data or
internal infrastructure was identified in the reviewed scope. Fixture
addresses use reserved test domains. Git commit author and committer fields
contain names and addresses, which remain public in existing history. The
workflow secret names are references to GitHub-managed settings.

For a confirmed exposure, suspend release work, revoke or rotate the affected
credential, and review its access history. Coordinate the response with the
owner. A new commit removing exposed material leaves the old history readable.

## Pending owner decisions

- Review GitHub-side refs, artifacts, release assets, secret scanning and push
  protection. Enable private security reports where available.
- Require the repository's existing read-only CI check on main. Protect the
  Thunderbird publishing environment with required reviewers and restrict
  deployment to main. Confirm the settings credential is repository-scoped
  with Administration read.
- Choose and approve a license after confirming contribution rights. The
  engine declares `UNLICENSED`. The SDK and plugin have no license declaration,
  and none of the three repositories has a LICENSE file. A consistent
  MIT OR Apache-2.0 option is proposed for review. The cached Rust manifests
  show mostly MIT/Apache terms, with Unicode and BSD obligations among the
  dependency declarations. 21 of 161 dependency manifests were unavailable
  from the local cache. Before approving a license or redistributing binaries,
  review the full target dependency inventory and include required license
  texts and third-party notices. The SDK has no third-party runtime Python
  dependencies, and the plugin bundles SDK code.
