#V ery likely to happen and/or people looking at it:

- GitHub releases in line with NuGet releases (Azure DevOps Pipelines config is incomplete at this point in time)
- Extend samples to demonstrate full end to end-wiring when using `Equinox.Handler` (see https://github.com/jet/equinox/pulls/55)

- `Equinox.Cosmos.Projector` - helpers to consume events from the Azure DocumentDb Changefeed (no blueprints as yet)
    - Maybe fully wired Kafka feeding example?

## Things that are incomplete and/or require work

This is a very loose laundry list of items that have occurred to us to do, given infinite time. No conclusions of likelihood should be inferred of any kind, but most represent things that would be likely to be accepted into the codebase (please raise Issues first though ;) ).

### Wouldn't it be nice - `Equinox.EventStore`:

EventStore, and it's Store adapter is the most proven and is pretty feature rich relative to the need of consumers to date. Some things remain though:

- Provide a low level walking events in F# API akin to `Equinox.Cosmos.Core.Events`; this would allow consumers to jump from direct use of `EventStore.ClientAPI` -> `Equinox.EventStore.Core.Events` -> `Equinox.Handler` (with the potential to be able to use alternate stores once one gets to using `Equinox.Handler` (which is store Agnostic))
- Get conflict handling as efficient and predictable as for `Equinox.Cosmos` https://github.com/jet/equinox/issues/28

### Wouldn't it be nice - `Equinox`:

- While the plan is to support linux and MacOS, there is a failing test on each, and basic validation of low hanging fruit in terms of polishing the developer experience has yet to be paved
- Performance tuning for non-store-specific logic; no perf tuning has been done to date (though some of the Store/Domain implementations do show perf-optimized fold implementation techniques). While in general the work is I/O bound, there are definitely opportunities to use `System.IO.Pipelines` etc, and the `MemoryStore` and CLI gives a good testbed to drive this improvement.
- Templates (select a backend and you get an app with a baseline config targeting that)

### Wouldn't it be nice - `Equinox.Cosmos`:

- Multiple writers support for `u`nfolds (at present a `sync` completely replaces the unfolds in the Tip; this will be extended by having the stored proc maintain the union of the unfolds in play (both for semi-related services and for blue/green deploy scenarios); TBD how we decide when a union that's no longer in use gets removed)
- performance improvements in loading logic (we read Tip and then re-read it when loading backwards atm)
- `_etag`-based consistency
- Perf tuning of `JObject` vs `UTF-8` arrays