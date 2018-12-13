Jet 😍 F# and Event Sourcing; open sourcing Equinox has been a long journey; we're _nearly_ there!

Please refer to the [FAQ](https://github.com/jet/equinox/wiki/FAQ) and [README.md](https://github.com/jet/equinox/blob/master/README.md) for background info and (**especially while we remain pr-release**), the [[Roadmap]] and excuses below.

----

TL;DR excuses, excuses, WIP, :under-construction:

Maxim: They say you should always release while you're still embarrassed to do so; **we are**.

Solution: claim we've not yet released ;)

Seriously: this is not released, it's a soft-launched open source repo at version 0.0.1. _It is **not** a proper open source project yet, unfortunately_.

- the samples need some more polish; see [#57](https://github.com/jet/equinox/issues/57)
- we need to make a `dotnet new equinox` set of template to allow people to get started easily - right now the `Web` sample relies on some messy `Infrastructure` which obscures the fact that things are actually pretty simple and sane as long as you stick to one store like most people would
- there is very little documentation, especially not in tutorial form (there is a low level spec-example in https://github.com/jet/equinox/wiki/Programming-Model in the interim, and [#56](https://github.com/jet/equinox/issues/56) has a WIP `Counter`
- There is a vague placeholder [[Roadmap]] for now, which is really an unordered backlog. There will be a significant update when this repo as a whole reaches 0.1.
- There is absolutely an intention to make this be a proper open-source project; we're absolutely not making that claim right now
- As noted in the contributing section, we're simply not ready yet (we have CLAs and legals all ready; this is purely a matter of having bandwidth given the priority of getting the system as a whole usable in terms of samples and documentation)...