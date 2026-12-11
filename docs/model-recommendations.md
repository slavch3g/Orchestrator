# LLM-52 model recommendations

`domain.model_capabilities` defines frozen, validated configuration contracts;
`application.model_recommendations.recommend_models` returns an advisory DEV/REV
plan. It performs no provider calls, writes, execution selection or dispatch.
Only the Orchestrator project/repository is accepted. No live model performance,
pricing or quota claim is supplied by the library.

Load a reviewed JSON configuration with `CapabilityCatalog.model_validate_json`,
`RecommendationPolicy.model_validate_json` and
`FounderPreferences.model_validate_json`. Pass these and a `RecommendationTask`
to `recommend_models`. Configuration revisions and the canonical input SHA-256
identify the exact inputs, including issue identity and acceptance digest. A new
configuration or plan digest is **not** a manifest refresh or approval. Keep the
existing explicit approved-manifest refresh process unchanged.

Each catalog profile names a provider, model, provider-specific reasoning label,
normalized reasoning tier, known support, maximum complexity, supported features
and independent DEV/REV quality ratings. Ratings are configured ordinal claims
on a 0–100 scale, not probabilities or measurements. Unknown support or quality
cannot meet a floor. Duplicate identities and inconsistent configuration fail
validation. No speculative model names or universal tier consumption ratios are
embedded in the implementation. Configuring a provider does not enable it.

Classification takes the greater of declared complexity and task facts:
documentation/tests/CRUD begin routine, implementation and medium risk begin
standard, architecture/security/debugging/review/quality-critical/high-risk work begin complex,
and exceptional task kind begins exceptional. Required minimum reasoning is low,
medium, high and Max respectively. For each role, candidates must meet the
greater of policy and task quality floors, the complexity, reasoning and feature
requirements, and known support. Founder preferences cannot weaken these gates.

Among adequate profiles, technical fit prefers ordinary tiers, then that role's
configured profile preference order, proximity to the preferred reasoning tier
(Extra High by default), and stable profile ID. This is an explicit configurable
planning heuristic, not a measured ranking of model intelligence. A stronger
task quality/capability requirement can eliminate all ordinary profiles: the
result then retains the exceptional recommendation and requires manual planning.
It never replaces that requirement with an inadequate Extra High recommendation.

Budget alternatives meet the same technical and quality requirements. They are
listed only when their positive configured resource units are lower on the same
named comparison scale. Missing or incomparable cost information does not prove
an alternative cheaper. This relative scenario is not a credit price, funding
permission or quota calculation.

Expected duration, quota and credit units are optional per-role ranges with explicit source
and uncertainty. A quota range also requires a window. Missing measurements stay
`None`/Unknown; duration never implies quota, and reasoning never implies a fixed
consumption multiplier. Scenario estimates are not observed consumption or
conservative dispatch bounds. No historical optimization is implemented.

The result always states `authorizes_execution=False`. It intentionally contains
no executable model envelope or selected execution request. LLM-53 will separately
enforce current approved manifest/model/funding envelopes, quota/reserve,
deadline and deterministic scheduler authority. Existing authorization model
allowlists and provider validation are unchanged. Advisory eligibility cannot
replace any of those checks or turn a recommendation into permission.

`require_pilot_eligible` rejects plans requiring manual planning. Nested tasks,
exceptional complexity/tier, medium/high risk, and absent adequate capability
cannot pass this advisory pilot guard. Existing authoritative dispatch checks
must still run independently; no new dispatch path is activated. Exceptional
requirements go to manual planning without automatic decomposition, child issue
creation, Max/Ultra execution or scope expansion. Autonomous pilot scope remains
flat, low-risk and Orchestrator-only.

Validation uses configured fictional profiles only. There are no live probes or
paid calls. LLM-52 adds no migration: the integrated
`0015_scheduler_integrations` head and both scheduler/integration ancestry chains
remain unchanged and undergo the existing PostgreSQL upgrade/downgrade/parity
regression suite.
