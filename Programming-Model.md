NB this is long and needs _lots_ of editing, having started as a placeholder in https://github.com/jet/equinox/issues/50. The original article mixed two concerns: the programming model, and the `Equinox.Cosmos` implementation of the store; Some has been moved into [[Cosmos Storage Model]], but this is still far from complete, and has no discernible story arc as yet - **edits are absolutely welcome, as this is intended for an audience with diverse levels fo familiarity with event sourcing in general, and Equinox in particular.**.

In F#, the Equinox programming model involves, per aggregation of events on a given category of stream:

* `'state`: the state required to support the decision or query being supported (not serializable or stored; can be held in a [.NET `MemoryCache`](https://docs.microsoft.com/en-us/dotnet/api/system.runtime.caching.memorycache))
* `initial: 'state`: the implied state of an empty stream
* `'event`: a discriminated union representing all the possible Events from which a state be `evolve`d (see `e` and `u` in the data model). Typically the mapping of the json to an `'event` `c`ase is [driven by a `UnionContractEncoder`](https://eiriktsarpalis.wordpress.com/2018/10/30/a-contract-pattern-for-schemaless-datastores/)
* `fold : 'state -> 'event seq -> 'state`: function used to fold events (real ones and/or unfolded ones) into the running `'state`
* `evolve: state -> 'event -> 'state` - the `folder` function from which `fold` is built, representing the application of the delta the `'event` implies for the model to the `state`
* `decide: 'state -> 'command -> event' list`: responsible for (in an idempotent manner) interpreting a `command` in the context of a `state` as the `events` that should be written to the stream to record the decision

When using the `Equinox.Cosmos` adapter, one will typically implement two further functions in order to avoid having to have every `'event` in the stream having to be loaded and processed in order to build the `'state` (versus a single cheap point read from CosmosDb to read the _tip_):

* `unfold: 'state -> 'event seq`: function used to render events representing the state which facilitate quickly re-establishing a `state` without needing to go back to the first event that occurred on a stream
* `isStart: 'event -> bool`: predicate indicating whether a given `'event` is sufficient as a starting point e.g.

## High level Command Processing flow

When running a decision process, we thus have the following stages:

1. establish a known `'state` (based on a given position in the stream of Events)
2. let the `decide` function look at the _request/command_ and yield a set of _events_ (or none) that represent the effect of that decision in terms of events
3. update the stream _contingent on the stream still being in the same State/Position it was in step 1
3a. if there is no conflict (nobody else decided anything since we decided what we'd do), append the events to the stream (record the new _position_ and _etag_)
3b. if there is a conflict, take the conflicting events that other writers have produced since step 1, `fold` them into our state, and go back to 2 (the CosmosDb stored procedure sends them back immediately at zero cost or latency)
4. if it makes sense for our scenario, hold the _state_, _position_ and _etag_ in our cache. When a reader comes along, do a point-read of the _tip_ and jump straight to step 2 if nothing has been modified.

See [[Cosmos Storage Model]] for a discussion of the role of the `sync` Stored Procedure 

## Example

The following example is a minimal version of [the Favorites model](https://github.com/jet/equinox/blob/master/samples/Store/Domain/Favorites.fs), with shortcuts for brevity (yes, and imperfect performance characteristics):
```fsharp
(* Event schemas *)

type Item = { id: int; name: string; added: DateTimeOffset } 
type Event =
    | Added of Item
    | Removed of itemId
    | Compacted of items: Item[]

(* State types *)

type State = Item list

let contains state id = state |> List.exists (fun x -> x.id=id)

(* Folding functions to build state from events *)

let evolve state event =
    match event with
    | Compacted items -> List.ofArray items
    | Added item -> item :: state
    | Removed id -> List.filter (not (contains state id)) 
let fold state events = Seq.fold evolve state events 

(* Decision Processing *)

type Command =
    | Add item
    | Remove itemId: int

let decide command state =
    match command with
    | Add (id, name, date) ->
        if contains id then [] else [Added {id=id; name=name; date=date}]
    | Remove id -> 
        if contains id then [Removed id] else []

(* Unfold Functions to allow loading efficiently without having to read all the events in a stream *)

let unfold state =
    [Event.Compacted state]
let isOrigin = function
    | Compacted _ -> true
    | _ -> false
```