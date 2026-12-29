Removed `CogHelperBase.dispatch_fetch`, which called a `fetch_object` no dispatcher implements, so it raised `AttributeError` from any real cog and was only ever exercised against a fake (#1254).
