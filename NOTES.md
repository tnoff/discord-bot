
## Progress 2026-12-13
- Stage 3 part 1 done: branch feat/search-pod-routes-resolved-tracks, PR open against main (driver puts resolved tracks on track queue as `{uuid}:resolved`; download submit now passes priority).
- Follow-up PR (after one release): delete process_search_results, /search-results/next, register_search_result, `_BrokerResolutionQueue` test double, 1Hz status polls.
- Local venv: scratchpad/venv (py3.13, core comes from pinned tag so discord_core tests not run locally).
