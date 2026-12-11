# SDSM - Structural Data State Modelling framework

SDSM is a Java library that keeps a live model of what several sources say - APIs, event streams, pollers, each telling a part - and tells each of many screens only what changed in what it shows.

SDSM is the right tool when:

- **several sources each tell a part** - [assembly](#assembly) joins what they say into one [structure](#structure), so a source lists what it knows now, and what it no longer lists is removed for it;
- **connections are known by their ends** - one end says it provides an [address](#addresses) such as `queue:orders`, the other that it requires it, and the link is drawn once both have, in whichever order;
- **screens show totals** - [derived properties](#derived-properties) and [groupings](#groupings) keep sums, maxima and minima over a node's children or a group's members up to date as they change, so a total is read like any other property;
- **many screens each show a different part** - a [view](#views) per screen, a selector and the keys it shows, is sent only the changes in what it selects, including what comes to match it and what stops matching;
- **screens take changes, not reloads** - [delivery](#delivery) sends a snapshot, then batches of changes - whole updates, never half of one, and no more often than the screen asks - so a screen keeps up by applying them;
- **some data costs a call per thing** - [demand](#demand) tells each source what the screens show and in how much detail, so it calls only for what is looked at.

For example:

- a platform - pods, queues and the calls between them, from the orchestrator, the broker and the metrics service;
- a plant - lines, machines and the conveyors between them, from the PLC gateways, the MES and the maintenance system;
- a trading desk - strategies, gateways, venues and the order flow between them, from the OMS, the FIX sessions and the risk system.

SDSM is not the right tool when you need:

- a **distributed**, multi-master graph store - SDSM is in-process and single-writer per structure;
- **complex graph queries** (paths, pattern matching, transitive closures beyond simple containment) - use a proper graph database;
- **historical / temporal queries** over past states - SDSM emits change batches but does not retain history beyond the current state.

## Modules

`sdsm` is the framework, published as `io.github.green4j:sdsm`; JDK standard library only. `sdsm-example` holds the examples and is not published - see [Example](#example).
Java 11 or newer; `./gradlew build` builds and tests everything.

## Getting Started

```java
// Two threads the structures are spread over, one for delivery timers, thread names "demo-...".
try (StructureRuntime runtime = StructureRuntime.create(2, 1, "demo")) {
    Structure s = runtime.newStructure();

    // The structure is changed inside a task; creation methods return the new object.
    Node svcA = s.submit(() -> {
        Node a = s.createNode("Service A", "service");
        Node b = s.createNode("Service B", "service");
        Output out = s.addOutput(a.id(), "out", "tcp");
        Input in = s.addInput(b.id(), "in", "tcp");
        s.createLink("edge", "tcp", out.id(), in.id());
        return a;
    }).join();

    View services = s.createView("services",
            "node[$type=service], between(node[$type=service])",
            null,
            DeliveryPolicy.minInterval(Duration.ofMillis(50))).join();

    s.subscribe(services.id(), batch -> {
        ChangeCursor cursor = batch.cursor();
        while (cursor.next()) {
            if (cursor.valueType() == ValueType.TEXT) {
                System.out.println(cursor.objectId() + "." + cursor.propertyKey()
                        + " = " + cursor.textValue());
            }
        }
    }).join();

    int status = s.propertyKeys().idOf("status");
    s.run(() -> s.setText(svcA.id(), status, "READY")).join();
    s.flushAll().join();    // hand over what the delivery interval still holds
}
```

## Structure

Each source tells a part - the orchestrator its pods, the broker its queues, the metrics service their rates - and a client that wants the whole would have to join the parts itself. A structure is the one graph they add up to: what each of them says, joined where it meets what the others say, and kept whole in one place. Three kinds of object and two relations:

```
Object   = Node | Port | Link          each: id, type, name, typed properties; a node or port: externalId?
Port     = (node, side in | out, declaration?)   declaration = (addresses, provide | require)
Link     = (out port, in port)
Contain  = (axis, parent node, child node)
```

The laws the structure keeps by itself:

1. **A port belongs to one node, a link joins an out port to an in port.** A node takes its ports with it, a port its links.
2. **Every axis is a forest.** An axis - `placement`, `stage`, `colour` - is what `contain(parent, child, axis)` builds: a node has at most one parent per axis, holds children on one axis only, and nothing is under itself, even across axes. One node stands on several axes, so a client lays the structure out by choosing one, with no second request.
3. **A link follows from declarations.** It is there exactly while one port provides and the other requires the same address, on opposite sides. Its type is the provider's.
4. **A path is a node's ancestors on an axis.** A node on an axis has one; two may share a path by names, and then a segment takes a type or an id.
5. **A property is said or derived, never both.** The structure keeps a derived one up to date.

What is left out on purpose: groups as a kind of their own (a container is a node with children, a set is a selector); relations other than containment and links (a tier, a topic, a shard is a property); copies of one deployment as a notion of their own (the copy is spelled into the address); and either end of a link naming the other (the address does, so sources arrive in any order).

Nothing is persisted. What a structure holds its sources hold too, so a restart asks them again rather than loading a copy that may have gone stale.

Steps `B01Objects` and `B02Contain`.

### One writer

A model written from many threads needs a lock around every read and has no order in which its changes happened. Every `Structure` is bound to one worker thread of its `StructureRuntime`, and its state is touched there only, inside a task - `run(...)` or `submit(...)`: no locks inside the model, and one total order of changes. Structures of one runtime are independent and progress in parallel - concurrency is between structures, not inside one. A task of one structure that reaches another sharing its thread runs that task there and then, as a nested call does; two structures on different threads that wait on each other wait for ever, so a task composes another structure's future rather than joins it.

Reads, views, subscriptions and interest are asked from any thread and answer with a future; asked inside a task, they are answered there and then. `flushAll()` is the exception: it is not for inside a task. A task can name its writer:

```java
s.run(KUBERNETES, () -> {
    Node pod = s.createNode(podName, "pod");
    s.setText(pod.id(), state, "Running");
}).join();
```

`run(sourceId, ...)` attributes every property the task writes to a source; the attribution holds for whatever the task calls and is restored when it returns. The id is the caller's own number - the structure stores it, compares it and never interprets it - and `sourceOf(keyId)` reads it back. Two sources can write different properties of one object and each can still tell what it is answerable for.

Step `B01Objects`; a writer named in `B09OwnKeys`.

### Properties

A value written a million times a second cannot afford a lookup by name and a boxed number each time. A property name is interned once into `PropertyKeys`, one dictionary for the process, so a key id means the same name in every structure; everything downstream - the typed setters, the compiled selectors, the change records - carries the `int`. Values are stored and delivered as `long` / `double` / `boolean` / text, never boxed; a `ValueType` says which, or `ABSENT` for a value removed. A stream of typed writes resolves its key ids once; the measured result is zero bytes allocated on the structure's thread per change, folds included, however many changes pass. What an object is - its id, name and type, where it sits, what it is joined to - the structure keeps itself under keys that start with `$`; they are listed at the end of this section, once what they name has been shown.

Step `B01Objects`.

### Paths

An object has no single position to name, since it is placed along several axes at once; it has one per axis: its ancestors from a root of the axis down to it. A segment is `name`, `type:name` where objects of different types share a name, `#id`, or `*` / `type:*` for any one; the forms mix: `/region:eu-de/#57/ingest-0`. `/ : # * \` inside a name are escaped with `\`. `resolve(axis, Path.parse(text))` gives the id, or -1, and fails if a segment by name alone matches more than one object; `pathOf(id, axis)` gives the path by typed names, which `resolve` takes back to the same object. Names outlive a run and ids do not, so a path by typed names is what to keep in a bookmark, a link or an external id.

Step `B03Paths`.

### Selectors

A client asks for a part of the graph by what it is, not by ids it cannot know in advance. A selector is a kind, `[key op value]` predicates (`=`, `!=`, `~` for a substring, `<` `<=` `>` `>=` between numbers), `under(axis, path)`, `between(e)` and `touching(e)` for links by their ends' nodes, `on(e)` for ports by their node, `,` for a union, `&` for an intersection, `!` for what a term does not hold, `[key]` for a value being there and parentheses: `node[$type=service], between(node[$type=service])`. `query(selector)` answers it once; a view or a grouping keeps it up to date as properties, placement, ends and the nodes of ports change. It stops short of a query engine on purpose. The grammar is in [`sdsm/README.md`](sdsm/README.md).

Step `B04Selectors`.

### Identity

The same pod seen again by the next poll has to reach the object already standing for it, not make a second one.

- **`$id`** - a `long` the structure assigns at creation, unique within it, stable for the life of the object and opaque: the handle every other call takes.

- **`$externalId`** - the id the sources name a thing by: a pod's UID, a queue's name. It is theirs, not the structure's, so an object holds it for life and no second object may take it. It is optional: a node the structure drew for an axis of its own is named by no source and has none. Given when a node is made (`createNode(name, type, externalId)`), resolved back through `findByExternalId(externalId)` on the structure's thread, so a source naming it again reaches the object already standing for it instead of making a second one. It can be selected on. A port has none of its own to give: a port of a node with an external id is known by the node's, its side and its name - `pod-uid-1<in`, `pod-uid-1>orders` (`Port.appendExternalId`) - so a name is one to a side of such a node, and a source measuring the port spells the same id.

  Sources naming a thing by the same id name the same object - the orchestrator and the metrics service both name a pod by its UID. Uniqueness is demanded across the whole structure, so ids that may clash between sources - the UIDs of two clusters - need a prefix (`eu-1:pod:<uid>`) from whoever writes them. The structure stores and compares the id and never reads anything out of it.

Step `B05Identity`.

### Addresses

A connection is often not observable. A pod's configuration says which queue it reads and which it writes; the two ends of that queue are seen apart, out of order, and sometimes far apart in time. So neither end names the other. A port declares an address instead - `provide(portId, address)` when the thing it stands for is reachable there, `require(portId, address)` when it is looking for it - and the structure draws the link as soon as both declarations exist, in whichever order they arrive. The link goes when either declaration does, is `isDerived()`, and cannot be removed or rewired on its own: it belongs to the declarations, not to the caller.

An address is one opaque text. Matching is equality, so the structure never needs its parts: scheme, host, path and whatever else are the caller's business, spelled into the text handed over. It is an intrinsic property of the port, so a selector finds who is waiting for what: `input[$address="queue:orders.eu"]`.

A port may declare several addresses at once - `require(portId, addresses)`, `provide(...)` alike - each matched on its own, so one input that reads whichever stream of a store it is asked for meets the output of each, and one output that answers for many feeds each of their readers. A link is named by the address it came from. A set is restated whole, in any order: only the links of addresses that came or went are drawn or taken, and an empty one withdraws. The port's `$address` shows them sorted, separated by a space; `addressCount()` / `addressAt(i)` give each. A selector compares each on its own: `input[$address="queue:orders"]` finds the input that declares it among others, `$address!=` one that does not declare it.

A link runs from an output to an input, and that is the whole direction rule: a providing input takes links from requiring outputs, a providing output feeds requiring inputs. A queue is therefore a node of its own, both of whose ports provide the same address - which is what lets `in-rate != out-rate` stand for a backlog, something a single link could not carry.

Step `B06Addresses`.

#### Copies of one deployment

Blue and green run the same pipeline and publish under the same names, so the name alone cannot say which copy is meant. The copy is spelled into the address - `blue:orders`, `green:orders` - so each colour meets its own, and what both read, a market's `prices`, carries no colour. Green reading blue's orders during a switch is one more address it requires, `require(port, List.of("green:orders", "blue:orders"))`, and restating the set without it takes the link away. The crossing is a declaration like any other: it shows in `$address` and in the link's name, can be one address and not another, and a selector finds every port of a colour by `$address~"green:"`.

Step `B07Copies`.

### Derived properties

A cluster's backlog is its streams' summed, and nobody should have to read the streams to add it up. A derived property is one fold - `derive(object, key, fold, Over)` - over the object's own properties, the children on its axis, both, or the members of a group a grouping made. A fold reads numbers, not units: a key is one quantity in one unit across the structure, and `SUM` is for what adds up - a rate, a backlog - while a lag or a share takes `MAX` or `MIN`. Two sources measuring one thing each write a key of their own, and a fold over the object's own keys makes the one a client reads. Beside a fold the structure keeps `<key>.known` and `<key>.total`, how many of its summands are known and how many there are, so a sum over half the streams is not taken for the whole.

The folds are `SUM`, `MAX` and `MIN`, and what else a screen shows is made of them: a mean is the `SUM` over `.known`, how many are down the `SUM` of a 0/1 flag the materializer writes, the worst state the `MAX` of its rank, a weighted mean one `SUM` of w·x over another of w; the division is the screen's.

Steps `B08Derive` and `B09OwnKeys`.

### Groupings

Forty links between two services, one per topic, are one line on a screen, carrying their summed rate. A set cut by a key is a node per key the structure keeps - `groupBy(name, type, selector, by...)`, its folds declared with `deriveEach(grouping, key, fold, Over.members(path))`. A path is a key of the member, or one hop and a key: `$from.`, `$to.` and `$node.` through an intrinsic id, `parent(axis)` to the node holding the member on an axis (`parent(placement)` alone is its id), so `groupBy("tiers", "tier", "node[$type=service]", "parent(placement)", "tier")` is a box per tier within each zone. A group's external id is `<name>:<key>`, the key's parts joined by `,` and a text that could be taken for a number or a flag quoted - `tiers:5` is not `tiers:"5"` - and while the grouping lives no other object takes an id under its name.

Step `B10Groupings`.

### Intrinsic keys

A client drawing the graph needs to know what each object is and what it is joined to, and should not have to ask for that apart from what it reports. What an object is, the structure keeps itself, under keys that start with `$`; everything else on an object is the caller's, and no name of the caller's starts with `$`, so `role` or `type` is free for whatever the model means by it. A receiver reads the shape of the graph out of the same records as everything else. The running example: a pod `ingest` writes the queue `orders`, a pod `billing` reads it, both in zone `eu-1` of the `placement` axis.

| Key | On | Given by | Changes | What the structure does with it |
|---|---|---|---|---|
| `$id` | every object | the structure | never | the handle every call takes, and what every change record names |
| `$name` | every object | the caller, on creation | never | a segment of a path - `/eu-1/ingest`; a port's name on its side of its node - `ingest>orders`; a link drawn from declarations is named by its address |
| `$type` | every object | the caller, on creation | never | a drawn link takes its provider's - `link[$type=queue]`; a path segment `type:name` tells namesakes apart; `Over.children(key, type)` folds over one type of child |
| `$externalId` | node, port | the caller, on creation | never | the id its sources name it by: named again, it reaches the same node, no second object takes it; a port's is its node's, its side and its name - `uid-1>orders`; a group's is `<grouping>:<key>` |
| `$axis` | a node holding others | `contain(parent, child, axis)` | fixed once it holds something | which forest it is a container in - what `under(axis, path)`, `pathOf` and `parent(axis)` walk |
| `$node` | port | the structure | never | the node it is on; a hop - `$node.zone` |
| `$address` | port | `provide(...)` / `require(...)` | restated whole | compared for equality: `ingest>orders` provides `queue:orders`, `billing<orders` requires it, and the link is drawn |
| `$role` | port | the same declaration | with it | `provide` or `require`: a link runs between one of each |
| `$links` | port | the structure | as links come and go | how many end here - `input[$role=require][$links=0]` is a need nothing meets |
| `$from`, `$to` | link | the structure | `retargetLinkFrom` / `retargetLinkTo`, on a link made by hand | the ports it joins; hops - `$from.rate` |

They are answered from the object's own fields, not from its property store, and hold the first key ids. A selector and a change record treat them like any other key, and a view that filters keys still delivers them, because what an object is is not what it reports. None is set, removed or derived through the typed setters; those that never change are read from any thread. `PropertyKeys.idOf` refuses a name that starts with `$` but these and a path through one - `$from.$node` - which is how a grouping names the parts of its key. What kind an object is - node, input, output, link - is no key: a change record carries it, and a selector starts with it.

`B01Objects`, `B02Contain` and `B11Views` print most of them and `B05Identity` `$externalId`; `B06Addresses` selects on `$address`, `$role` and `$links`, `B10Groupings` groups by `$from.$node`.

## Views

A screen showing one region must not be sent every change in the other nine, and must learn that a pod has moved into its region without asking again.

**Clients look through sets.** A view is named and long-lived: a selector, the keys it carries, a delivery policy, and a membership that follows properties, addresses and placement as they change. It watches the structure and is not part of it: no selector finds it. It is made by `createView`, changed by `setViewSelector`, `setViewPropertyKeys` and `setViewDeliveryPolicy`, and removed by `removeView`, which tells its subscribers so. A subscriber attaching through `subscribe` gets a snapshot of what it holds, then deltas, and leaves through the `Runnable` it is handed; it attaches once, and a snapshot again is `snapshotView`.

A view carries the shape of the graph, not only its values. A relation an object has exactly one of is an intrinsic property of that object - a port answers which node it is on, a link which ports it joins - and containment, the one relation a node can have several of (a parent per axis), arrives as `CONTAINED` / `UNCONTAINED` records naming the child and the parent. A receiver can therefore build and keep a copy of what a view holds out of the batches alone, with no access to the structure and no dictionary of its own: a record carries the name of its key. A snapshot says what is there before it says anything about it, so a record naming two objects is never read before both have arrived.

Step `B11Views`.

## Delivery

A screen redrawn for every write would flicker through states no source ever told, and fall behind sources that change faster than it draws.

**A subscriber is told in whole batches.** A batch is internally consistent, and never a callback per change. A write that changes nothing is dropped: a source that says the whole of its scope every round writes mostly what is already there. A view owes a property, not a history of one: the value delivered is the one the structure holds when the batch is built, which is also what a snapshot of the view would say. A batch is a flat `long[]` of fixed-width records plus a `char[]` for text, read through a `ChangeCursor`, and it comes back to the engine empty to be filled again.

### Tasks

A subtree seen half built is a state no source ever told. Everything a task changes reaches subscribers as one batch - so a whole subtree can be built, wired and populated before anyone is told about any of it. The future completes once the task has run. A task that fails is not rolled back: what it did before failing is delivered like anything else.

### Pace

A metric that changes a thousand times a second is read by a browser twenty times a second, and the browser needs the last value, not the thousand. A view's `DeliveryPolicy` is a lower bound on the interval between deliveries: `onChange()` delivers at the end of every task that changed anything, `minInterval(duration)` holds deliveries that far apart and coalesces whatever happens in between; `flushAll()` hands over what is held without waiting for the interval. By the time a task's future completes, a view delivering `onChange()` has called its subscribers with the task's batch, and a view with a `minInterval` holds it until the interval has passed.

### Catching up

A subscriber that has fallen behind - a tab that slept, a socket that stalled - cannot catch up on deltas it never saw. `snapshotView(viewId, subscriber)` re-states a view to one subscriber: a complete snapshot built from current state, holding whatever the view still owed, which goes to the others first. With a delivery executor a delta already on its way can still reach it ahead of the snapshot, and what it said is in the snapshot: a receiver takes a snapshot as the whole view, and no delta after it repeats what it holds.

### Threads

A subscriber writing to a slow socket must not hold the model up while it writes. `withDeliveryExecutor(...)` hands subscriber callbacks to an executor of the caller's own; without one they run on the structure's thread and a slow subscriber holds up the model. Batches travel to the delivery thread and back through per-view queues, so a delivery executor that falls behind holds the drain back and the changes keep coalescing rather than piling up; a task's batch is queued there by the time its future completes, if the queue has room. A view that goes tells its subscribers there too, and a subscriber is told of each failed call through `onError` and let go at the third running. A subscriber that answers every delta with a change is answered in turn: without an executor and with `onChange()` that holds the structure's thread for ever, so such a view takes an interval or an executor.

Step `B12Delivery`; a delivery executor of its own in the `newa` package of the example.

## Assembly

A poller that lists every pod each round should not have to remember what it listed last time to say what has gone.

**An object lives while its source says it.** It belongs to a (source, scope); what the scope does not repeat by `complete(scope)` goes, and repeating a version costs nothing unless [more is wanted](#demand) now of what it reached.

Assembly is a layer above the structure: it resolves identity, compares versions and sweeps, and its only way in is the public API a caller has. A `Source` is attached to a loop - `loop.attach(sourceId, source, materializer)` - and pushes what it sees into the `Feed` it is given; the feed keeps the last observation per id and hands what it holds when the loop wakes to the structure as one task; a round may take several. The feeds of a `LoopGroup` run on its loops, one or more to a thread. The loop writes nothing and waits for nothing, so a source that has gone quiet - or a structure that is busy - holds up no other loop. While a batch is in flight the loop goes on coalescing, so a source talking faster than the structure writes costs batches, not queue.

An observation carries the id the source names the thing by, the scope it belongs to, and the source's own version of its state. The version is compared, never read into. The scope is the source's own number for a part it can speak for as a whole, and a round speaks for its scope only. A source that reports its removals instead says `removed(externalId)` and is never swept.

`Materializer` runs on the structure's thread, inside that task, and writes through `Emit` - a class, not an interface anyone can be handed: the structure is not in its reach, so it cannot start a task, wait on one, or read around what it is writing. Every object it names, it names by the id its source knows it by, so materializing twice reaches what the first time made: a node by its own, a port by its node's, its side and its name - so `emit.input(node, name, type)` takes a node with an external id. An observation says where its node is now, so `emit.contain` takes a node from the parent it had on that axis. What an observation reached last time and does not reach now goes with it.

Two clusters putting themselves in the same region both say the region is there, and it outlives the first of them to stop - sweeping takes away what nothing claims any more, not what one thing stopped claiming.

A feed is `LOADING` until its source completes a scope, then `CONVERGED`. `unavailable(reason)` makes it `STALE` and stops sweeping: a source that cannot see is not a source saying something has gone. The materializer is told, so it can put that in the graph - what staleness means for what the source told is its to decide, and to the structure `state` is an ordinary property.

Step `B13Feed`.

## Demand

Whether a stream flows comes with the listing; its backlog is one API call per stream, wasted on the five hundred streams folded away on every screen.

**Only what is looked at is paid for.** Interest is a detail level per object, the highest any client asks for; a property a source supplies from level L is written and asked for only while someone wants L.

A client says two things, and they reach opposite ends. A view says what of the structure the client is sent, and asks no source for anything. An interest says what is worth fetching into the structure - `structure.setInterest(client, Interest.of(COARSE).at(nodeId, FINE))` - and reaches a source as a level per thing, on the loop thread: `detailLevelChanged(externalId, level)`. That is the only place work can be saved, because only the source knows what a fetch costs.

A level is one of three: `OFF`, not wanted at all; `COARSE`, a thing on the screen - what it is, where it sits, whether it is well; `FINE`, everything known about it. While no client has spoken, everything is wanted at `FINE`.

A thing one client has put away stays whole while another is showing it. An interest is replaced whole rather than amended: a client whose screen has just changed knows what it shows and does not know what it told anyone last time. An object no client has named is wanted at that client's base level, which is what a thing arriving under a collapsed parent gets until the client speaks again.

A source declares what it writes that is not worth writing at every level - `suppliedProperties()` - and a property named there is written only while the thing it belongs to is wanted at that level or higher. When demand rises, an observation the source made once told writes what is now wanted, even of a version already seen - one from a round begun after, or one offered after another of the same thing was, as a source fetches what it offers of a thing one fetch after another; when it falls, what the source would no longer send is removed at once rather than left standing: a value nobody is paying for is not a value anyone should be shown. That is also why a predicate never matches what is unknown, either way round - `cpu!=0` holds no object whose `cpu` is not supplied, rather than holding all of them.

Collapsing and expanding stay in the client and reach the structure as nothing but a new interest; what a source does with a level is its own business, and one that pays nothing per observation may ignore it.

Being unwanted is not being gone. A thing a source was told to stop looking at is not swept for not having been seen, so what a client puts away is still there to expand back to.

Step `B14Demand`.

## Example

`sdsm-example` is not part of the framework. Its `basic` package is a ladder, one topic a
step, each using only what the steps before it showed; `./gradlew :sdsm-example:runBasic
-Pstep=<n>` runs one and prints what it did.

| step | shows |
|---|---|
| `B01Objects` | nodes, ports, links, typed properties, a link moved by hand, cascading removal |
| `B02Contain` | nodes holding nodes, axes, what is refused: a cycle, a second parent, a second axis |
| `B03Paths` | where a node is by names, namesakes told apart by type or id, any one by `*`, what is ambiguous |
| `B04Selectors` | kinds, values, numbers, what is absent, `!`, `[key]`, `under`, links by their ends, ports by their node, `,` and `&` |
| `B05Identity` | external ids: given to a node at creation, a port known by its node's, found again, one object at a time |
| `B06Addresses` | links drawn where addresses meet, a need nothing meets, several addresses on one port, a queue between two services |
| `B07Copies` | two copies of one pipeline, the copy spelled into the address, what both read, one copy reading another's and no longer |
| `B08Derive` | a node's sum and maximum over its children, nested, with how many are known |
| `B09OwnKeys` | one value out of what two sources each say about the same thing: a fold over an object's own properties, writers named per task |
| `B10Groupings` | links bundled by their ends and topic, a sum per bundle, bundles following their links, a grouping removed |
| `B11Views` | a snapshot then deltas, key filters, membership following a property and placement, containment records, changing a selector and keys, leaving, a view removed |
| `B12Delivery` | a task as one batch, a write that changes nothing, a task that fails, held deliveries asked for, a subscriber re-snapshotted |
| `B13Feed` | a source and a materializer: versions, sweeping a complete round, what an observation no longer reaches, a blind source that sweeps nothing, scopes, a deletion heard between rounds |
| `B14Demand` | interests per client, levels, what a source is told and what is dropped, the same version fetched again for more, a view that is sent the drop, a thing not wanted at all |

The `demo` package puts the steps together: a small web shop that lives on its own - load
wanders, a service falls over and comes back, one is scaled out, one is deployed and one taken
away - watched by one source and drawn on a terminal, `./gradlew :sdsm-example:run`. Services
never name each other: each says what it is reachable at and what it calls, and the structure
joins them; a tier sums its services' requests and counts those that are down. The screen is
drawn from `ClientView`, what the view holds as the client holds it, built out of the delivered
batches alone, so what is on it is what a browser at the other end of a socket would have been
able to draw.

The `newa` package serves the same model over a websocket rather than drawing it:
`./gradlew :sdsm-example:runServer`, then `{"op":"subscribe","view":"topology"}` brings a
snapshot and the deltas after it, and `{"op":"interest","base":"COARSE"}` takes the requests
per second off the wire, since the source says they are worth writing only at `FINE`. Delivery
runs on the server's own threads, a frame is rendered once per publication rather than once per
session, and a session that cannot keep up is skipped and re-synchronized rather than
disconnected. The join is the package itself - `ViewChannel`, `ClientFrames`, `ViewsApi` - on
[newa](https://github.com/green4j/newa); it is not published, because the protocol is a choice
and not a mechanism, and it is short enough to copy onto another server. The framework does not
know a websocket exists.

## License

MIT. See `LICENSE` in the repository root.
