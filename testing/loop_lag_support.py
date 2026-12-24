'''
What a pod's tests do so its manifest has `event_loop_lag_seconds`.

Every pod's entrypoint hands its main coroutine to `run_loop`, which runs it beside an `EventLoopLagMonitor`, and the
monitor registers the gauge when it is built. A pod's CLI tests replace `run_loop` or never reach it, so no test of the
pod created the gauge and the otel-contract plugin, which only documents what a run emitted, left it out of the
pod's `telemetry.yaml`. Running the pod module's own `run_loop`, unmocked, on a coroutine that does nothing is what
makes the pod's run emit it.
'''


def runs_beside_the_loop_lag_monitor(run_loop) -> bool:
    '''Run `run_loop` (the pod entrypoint's own) on a coroutine that does nothing; True once that coroutine ran.'''
    ran = []

    async def work():
        ran.append(True)

    run_loop(work())
    return bool(ran)
