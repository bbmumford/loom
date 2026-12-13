# Changelog

## [0.7.0](https://github.com/bbmumford/loom/compare/v0.6.0...v0.7.0) (2026-12-13)


### ⚠ BREAKING CHANGES

* node.Protocol, ProtoNoiseUDP and the node Proto* constants are replaced by aether.Protocol and its constants (DialAndAcceptMesh, SetupMeshSession and AcceptIncomingMeshSession take aether.Protocol); ports.ReachAddress.RawProtocol is removed; transport labels are aether's names ("noise", "ws", "tls" where "noise-udp", "websocket", "http" and "https" were written).

### Code Refactoring

* one transport enum, aether.Protocol, and one transport vocabulary from advertisement to dial ([2bc9017](https://github.com/bbmumford/loom/commit/2bc90175e95b67a679817eea97e5f14c19bead78))

## [0.6.0](https://github.com/bbmumford/loom/compare/v0.5.0...v0.6.0) (2026-12-13)


### ⚠ BREAKING CHANGES

* a VL1 config with Enabled true and UDPPort 0 now binds an ephemeral port instead of starting no listener; a negative or above-65535 UDPPort is refused by Validate.

### Features

* VL1.Enabled is the VL1 listener's one switch, UDPPort 0 binds an ephemeral port, and every reader of the node's VL1 port reads the port bound ([54df277](https://github.com/bbmumford/loom/commit/54df27785e044b97fd45c6723cc2ad4576dc11c6))

## [0.5.0](https://github.com/bbmumford/loom/compare/v0.4.0...v0.5.0) (2026-12-13)


### ⚠ BREAKING CHANGES

* node.MeshSwarmTransport, node.NewMeshSwarmTransport, node.ErrPeerNotRegistered, node.SystemResources, node.DetectSystemResources and node.ParseResourceString are removed; use meshswarm.Transport, meshswarm.New, meshswarm.ErrPeerNotRegistered and node/capabilities.

### Code Refactoring

* node names the swarm transport meshswarm.Transport, and its alias and the unused resource helpers go ([4ac0f13](https://github.com/bbmumford/loom/commit/4ac0f1328dbaea34de514b7a0579ef41e146317b))

## [0.4.0](https://github.com/bbmumford/loom/compare/v0.3.0...v0.4.0) (2026-12-13)


### ⚠ BREAKING CHANGES

* ports.ReachAddress.NATClass is removed; read NATMapping and NATFiltering.
* every rpc.Handler a registry takes must declare Risk.

### Features

* a registry refuses a handler that declares no risk class ([8ca9cab](https://github.com/bbmumford/loom/commit/8ca9cab2e3b6714aeb003bb7527c781857fc23be))
* an operation declares its risk class beside its effect class ([db28aa1](https://github.com/bbmumford/loom/commit/db28aa10a697dde56decbb9d6536ca1d34c28cc2))


### Bug Fixes

* loom requires aether v0.4.0 and ledger v0.2.0, whose NAT mapping and filtering pair it grades, reports and bridges ([b5d1d1b](https://github.com/bbmumford/loom/commit/b5d1d1bb4805bb489cb416854271909d7fa49e61))
* loom requires golang.org/x/net v0.64.0, whose idna package checks each DNS label's length before converting a hostname, so a long invalid hostname no longer costs unbounded CPU ([e20d644](https://github.com/bbmumford/loom/commit/e20d6440d8850f698953ce111543f352b51ef32b))


### Code Refactoring

* loom grades, reports and bridges the NAT mapping and filtering pair ([f6cd14b](https://github.com/bbmumford/loom/commit/f6cd14bb498c48a3cd9fe2bd135e846817017d6a))

## [0.3.0](https://github.com/bbmumford/loom/compare/v0.2.0...v0.3.0) (2026-12-09)


### ⚠ BREAKING CHANGES

* Gateway.Enqueue is removed (use EnqueueAuthorized), and FilePeerStore.StartPeriodicSave is removed (the Runtime saves its peer store periodically itself).
* the responder no longer answers the G2 single-value digest probe or the G3 rumor and G5 rumor-ACK frames, and the engine has no topic registry, Publish, Query or Subscribe, no rate limiter and no Stats. A directory record's push is the lad.directory broadcast, so a node of this version and one of an earlier version exchange records only by G1, GB, G4 and G6.

### Features

* the directory's exchange driver lives in core/directory/gossip over swarm's frame codecs, and its push is a swarm broadcast ([72d2352](https://github.com/bbmumford/loom/commit/72d23528929f9ba70fce0af0dc8b8dffe421ad65))


### Code Refactoring

* EnqueueAuthorized is the gateway's one entry, StartPeriodicSave and the dead QUIC fallback go ([f433d0e](https://github.com/bbmumford/loom/commit/f433d0e263f6ba211d2f8a0bf02de378a02de990))

## [0.2.0](https://github.com/bbmumford/loom/compare/v0.1.0...v0.2.0) (2026-12-07)


### Features

* an any-of capability arm, judged by the same Authorizer as one capability, and refused empty at registration ([37eee6b](https://github.com/bbmumford/loom/commit/37eee6bcd2bf29537fe108ec412696d39c3cc29a))

## [0.1.0](https://github.com/bbmumford/loom/compare/v0.0.6...v0.1.0) (2026-12-03)


### ⚠ BREAKING CHANGES

* a node of this build refuses mesh sessions with a node whose build offers no swarm.frames entry.
* Runtime.AddDiscoverer takes github.com/bbmumford/reach/discovery.Discoverer instead of github.com/ORBTR/aether/discovery.Discoverer.
* the field's descriptor name and protojson key are authorPubKey, and its Go names are AuthorPubKey and GetAuthorPubKey (were AuthorPubkey, GetAuthorPubkey). Only loom imports core/directory/gossip/pb (estate grep), and nothing reads the record as protojson.

### Features

* a call carries the client address its edge verified to every node it reaches, and the serving node lifts it for a call without a sealed principal too ([0215e79](https://github.com/bbmumford/loom/commit/0215e7963c35a8658ea3aa877a312e5e32d6b217))
* a call carries the payer its edge resolved to every node it reaches, and the serving node lifts it for its handler ([5531509](https://github.com/bbmumford/loom/commit/5531509014ae503ef2f6b8db88e1247eb43dc3d8))
* a handler stream's handler sees the client address its opener's edge verified, as a unary call's executor does ([5672b45](https://github.com/bbmumford/loom/commit/5672b45d853748ef231d812ebbe2948c4841eb3b))
* a transport that takes three stuck-kills within 30 minutes is held off for an hour by the dialer and the upgrader ([808ca5f](https://github.com/bbmumford/loom/commit/808ca5fdcfc5b7304753adee4c77ee1283c6c82e))
* an installed declaration reader reads each handler's contract at registration and writes what it declares onto the stored copy ([a0a1d89](https://github.com/bbmumford/loom/commit/a0a1d89ab76426d17e053de56408fd3b788686f0))
* an operation may declare HTTP routes beside its /rpc route, and RegisterAllWithBridge serves each on the operation's own Middleware and dispatch ([0dcc9a0](https://github.com/bbmumford/loom/commit/0dcc9a0b975656579dbbeff3b81b8146bdefed53))
* every mesh session requires swarm's frame protocol version, so a node whose swarm frames differ is refused at the handshake ([b91e8d4](https://github.com/bbmumford/loom/commit/b91e8d4ecabc1ea086cc62f90f891e800e919529))
* **HandlerRegistry:** export PresencePolicy getter ([9647e3d](https://github.com/bbmumford/loom/commit/9647e3dd249e7a9cae4d9b91a83572807b67e212))
* loom's debug loggers live in argus's registry, so argus's switch, tag list and namespace listing reach them ([8a0c190](https://github.com/bbmumford/loom/commit/8a0c190d15b154c06b8928be66af238bce239d07))
* node CallerNode, the peer node a mesh request arrived from ([ad1151f](https://github.com/bbmumford/loom/commit/ad1151f6f3c40762f65a5296b29d93a3d7d25395))
* node configuration logs its refusals and defaults through mesh.node.config, and the snapshot endpoint logs each request through mesh.node.http ([88f5962](https://github.com/bbmumford/loom/commit/88f59624f720ece6ba979f56ad66e4a98fe744d4))
* node publishes each role endorsement it holds, and a role releases named secrets beside database groups ([88035d8](https://github.com/bbmumford/loom/commit/88035d87f1167eeaeb48c7b4c69d74656599ae74))
* node storage logs its reads, writes, backend fetches and manifests through its debug namespaces ([4b8f673](https://github.com/bbmumford/loom/commit/4b8f67356d28dc63825587d6da342dd88e33735f))
* **node:** a database group's key is released only under the node's role endorsement ([3afc04b](https://github.com/bbmumford/loom/commit/3afc04bdda7e50b8a1becdb9159a2a54957f2ac1))
* **node:** expose failover-chain rung and winner cap through RoleTakeover config ([ebd6880](https://github.com/bbmumford/loom/commit/ebd68809c64cde11aa920920ce1eccf91933d3ff))
* **node:** wire the two-arm on the MESH enforcer (validateTenantScope), non-breaking ([ac6e88c](https://github.com/bbmumford/loom/commit/ac6e88c5a6693c005365ab82b78604ecddac511e))
* rpc Registry.Derive, and EnforceAt, the recording judge for a check point held outside a Registry ([7b98290](https://github.com/bbmumford/loom/commit/7b9829014dda965a71748c243b05f44b43a314d2))
* **rpc:** add Handler.Requirement, inert alongside Scope ([64bc92c](https://github.com/bbmumford/loom/commit/64bc92cc7c1d2a3323bae675f4c356e5c48eee69))
* **rpc:** export only handlers this node executes to the mesh handler registry ([8003799](https://github.com/bbmumford/loom/commit/8003799891cc4fec066de7d978d9aed605655cb6))
* **scope:** add opaque OwnerScope + consumer-set owner partition (no global) ([4fc90ff](https://github.com/bbmumford/loom/commit/4fc90ff3c6f4272c7f54608bc2a71770d81adc16))
* **scope:** add ScopePartition opaque tag + re-exports ([a54faa0](https://github.com/bbmumford/loom/commit/a54faa0a2f16cac93c37a4181b0ec53818dc2c83))
* **slog:** a neutral structured-log adapter ([0010335](https://github.com/bbmumford/loom/commit/0010335247da31b9bb6887fda0a9ab70351fed1e))
* the bloom filters log their sizing, decoding and scopes through mesh.internal.bloom, and a disabled debug line costs one atomic load ([a798ec6](https://github.com/bbmumford/loom/commit/a798ec683227527787069ff7af430663aef51af4))
* the gossip directory record names its author key authorPubKey, as the ledger record does ([4546223](https://github.com/bbmumford/loom/commit/4546223b1327b37b2291a7463b3365efeb51ba05))
* the handler registry logs each call it refuses through mesh.node.handler ([c070709](https://github.com/bbmumford/loom/commit/c07070986596f1ad38549e93c5883e607ecf7ecc))
* the LAD file carries the lad file kind, and a LAD file of another kind or written before the stamp is rebuilt from gossip ([f46da3a](https://github.com/bbmumford/loom/commit/f46da3a44c32fa131ed9fb7b4a78bde1ccc543b3))
* the swarm directory counts the records its projection cannot decode, apart from the gate's rejections ([d1287de](https://github.com/bbmumford/loom/commit/d1287de684c355f70d667ba54f344c8f023544a8))
* the swarm-over-aether transport is its own package, meshswarm ([9192f4d](https://github.com/bbmumford/loom/commit/9192f4dbdd4af8dacdcec6edfe3d5b7e1c27243c))
* the task packages log admissions, offers, bids, awards, assignments, queue moves and transport hand-offs through their debug namespaces ([b7f24b4](https://github.com/bbmumford/loom/commit/b7f24b47e9517c0bf38625814228dc64761ce63b))


### Bug Fixes

* a byte-stream mesh dial whose peer refuses the wire version set is recorded as a failed dial, and the refused session is neither counted nor registered ([fcd38b9](https://github.com/bbmumford/loom/commit/fcd38b9c6a9fe5fbd4752fd8e4520fccc8eac8a5))
* a call naming its target node is judged by the operation the named node's record lists, whatever role the call names ([08390e3](https://github.com/bbmumford/loom/commit/08390e355602b83f762273cb5486db0ab5ee5dd7))
* a call naming its target node is refused before send, typed and naming the operation and the node, when no record of that node lists the operation ([f6b3ff0](https://github.com/bbmumford/loom/commit/f6b3ff00cd194a1410d859edfc34bcbd2a999a91))
* a call runs at most once unless its operation declares itself repeatable; an Unsafe call goes down one route and fails over only before it was sent, an unanswered send is ErrAmbiguousEffect, the receiver dedups on principal, handler, logical id and payload digest with in-flight coalescing, and a relay never runs what it relays ([f1550f0](https://github.com/bbmumford/loom/commit/f1550f0a25c9bb52cc6e9d5819cc7d9131bb1481))
* a deadline refusal answers 504, and the trust and refusal comments say what the code does ([51c98a6](https://github.com/bbmumford/loom/commit/51c98a6306e8fc7a927296545da2c67c35511f6c))
* a fleet.peer record dated more than ten minutes past the receiver's clock is not held and outranks no one, so a holder's dead machine with a fast clock no longer blocks its replacement ([d408eb5](https://github.com/bbmumford/loom/commit/d408eb59a28a62210f9fafffb09f78867518289f))
* a forwarder sends only to the operation's answerers and refuses typed, naming the operation, when there is none and no target ([1f8a168](https://github.com/bbmumford/loom/commit/1f8a168e611e8ed8768aa2f8846ddd0c8f616170))
* a grade or deadline refusal keeps its type across a hop, and an expired request is refused typed ([b654736](https://github.com/bbmumford/loom/commit/b654736838829b90602ed84765b5637b5d8442f5))
* a handler declares its exposure and no HTTP mount reaches a mesh-only one; a registry lists the domains its endpoint only calls in a catalogue; a stream's error carries its status and refusal kind ([feb8c66](https://github.com/bbmumford/loom/commit/feb8c666ca82358dbea8b27d80f37bc7cddcbffd))
* a handler's coded refusal crosses the mesh hop with its 4xx status and code, rebuilt at the origin, so a bridge proxying the call answers the far handler's own status and code ([4970ae7](https://github.com/bbmumford/loom/commit/4970ae7531e32bb63b8324076e9a79837c4de00c))
* a handler's conflict reaches the caller as a conflict across the mesh and over HTTP ([0b8eeab](https://github.com/bbmumford/loom/commit/0b8eeab9b54d0a97c37c9b9fab84b5220c2b9b0b))
* a mesh handler stream ends with a typed end frame carrying the HTTP stream's four fields, so the opener reads the handler's failure as an HTTP stream reports it, never a clean end in its place ([0b54194](https://github.com/bbmumford/loom/commit/0b541947cb8656cdc0a4777b1eeb026d7c9cf769))
* a mesh session runs one keepalive, which records the probes lost before each answer and holds every session to the plan's Strikes; every mesh session claims its setup and per-pair streams; the quic KeepAlive and nat STUN settings nothing reads are no longer set; js is stated as no target ([d690874](https://github.com/bbmumford/loom/commit/d690874bc9d34a5c9a2434f1df9e247fcd97bf1e))
* a middleware Before hook's conflict reaches the caller as a conflict, locally and across the mesh ([89b57be](https://github.com/bbmumford/loom/commit/89b57be26b9da5ba2306f36aaa74014699c0e874))
* a node held until ready refuses every call as starting; the peer record lists the committed catalogue of what the node dispatches, published synchronously; the mesh export is all or nothing; the registry hands out copies ([41753be](https://github.com/bbmumford/loom/commit/41753bebd163d9c6cac9dd77a7b3aa005059a9e0))
* a node states one private address, the ladder's filtered answer, and the dev platform stops answering PrivateIP with an unfiltered interface walk ([a9c1ac8](https://github.com/bbmumford/loom/commit/a9c1ac8a46fc33c4d9ca605ca03528f046b785a9))
* a peer record names what each listed operation requires of a caller, and a call to an operation whose adverts name different requirements is refused before it leaves ([a932a56](https://github.com/bbmumford/loom/commit/a932a5644306e11427dbb8d37fc86fa04c4d43ee))
* a refusal its recorder cannot record stands in scope, rpc and handlers, joined with ErrRefusalUnrecorded ([baef87c](https://github.com/bbmumford/loom/commit/baef87cbfbb30c4f2de1a70024d30a8d5f4c7955))
* a restricted rule cannot close a self-owned topic the policy opens ([825df70](https://github.com/bbmumford/loom/commit/825df70a655970b34e8a8651d897c3c2d9620948))
* a transport recovers from its stuck-kills only through gossip successes on that transport ([b82ee4f](https://github.com/bbmumford/loom/commit/b82ee4f8218be8b636d219a88272bad60b5b1b26))
* a typed stream reset slows the session's opens and brings its stream back; stream 1, the swarm stream and the gossip pair reopen on the live session, gossip's writes fit the bounded queue, and a consumer that stops reading gives the peer's credit back ([e15bda0](https://github.com/bbmumford/loom/commit/e15bda0c4a898140973aa0843428bef1a6ffa873))
* an anchor key counts through its freshest endorsed node, each endorsement is verified once, a reloaded key list reaches the running gate, and the gate refuses a node attesting about itself ([871b563](https://github.com/bbmumford/loom/commit/871b563d74e39a854cf95937208358f668368ad7))
* an observer attestation counts only from a node whose fleet.peer record carries an endorsement a listed anchor key signed, and the K-of-N quorum counts distinct anchor keys ([3e8b3d9](https://github.com/bbmumford/loom/commit/3e8b3d9c426a6bf6c17709b64a2686ecb63af894))
* **anchor:** the mesh's bootstrap admission check ([4315ddd](https://github.com/bbmumford/loom/commit/4315ddda9585d5d6dde09d13bde73cded5509072))
* **anchor:** VerifyBootstrap field names are lowerCamelCase, and its refusals name them ([4a3c848](https://github.com/bbmumford/loom/commit/4a3c84841fa2b648ed5d8ff512fd8fa4dde71b16))
* call aether's partition-named API ([eed680c](https://github.com/bbmumford/loom/commit/eed680c6923d6fbccbeca1d18e14d08fe4040ddd))
* **capabilities:** the copy in use reports a failing gopsutil probe at load and carries node/resources_test.go's cases ([a8edec4](https://github.com/bbmumford/loom/commit/a8edec4ece360444e7b2e6c6b524de5f80b252c3))
* **compose:** SetEnabledRoles withholds nothing, so say that ([8823b2d](https://github.com/bbmumford/loom/commit/8823b2daf6566f5f1745aeef88f0a4e7dd5b0da8))
* **contracts:** mesh_transport.proto field names are lowerCamelCase ([3c742ae](https://github.com/bbmumford/loom/commit/3c742aec0e4b7becc0571d0075cabb7fba6781fc))
* **directory:** a node publishes latency samples only on the topic its own id forms ([2054ea4](https://github.com/bbmumford/loom/commit/2054ea4f616e72497f2b850f85d74097d65af4e4))
* **directory:** a publish rule covers the one topic it names, so a role's writers reach no other role's topics ([200c862](https://github.com/bbmumford/loom/commit/200c862ea1ee2f85ddcc964e1efa31e779da2814))
* **directory:** expiring role endorsements beside the anchor endorsement ([134e1cf](https://github.com/bbmumford/loom/commit/134e1cf6b73d6f934af1d1cca7d2c75a377cc980))
* **directory:** open meshdb.member to every key-bound node in the baseline trust seed ([6f501f8](https://github.com/bbmumford/loom/commit/6f501f8aae878b2d60576efcd175f3fed62f4379))
* **directory:** read and store the record partition as Partition ([859856b](https://github.com/bbmumford/loom/commit/859856bad57e6b64cf67d6c21e636af634d59f61))
* **directory:** the projected record's scope field is Partition ([f276ff2](https://github.com/bbmumford/loom/commit/f276ff241ee1d1dda290dc3b3240611e8ea29e57))
* **dispatch:** a cached call and an in-process call refuse an undeclared operation class too ([625db43](https://github.com/bbmumford/loom/commit/625db4376529f89604b37788bec7a59d5fbd873c))
* **dispatch:** a response carries a conflict kind beside denied, and HWPCaller returns a stamped conflict as an error that errors.Is matches to ErrConflict ([27a26dd](https://github.com/bbmumford/loom/commit/27a26ddbff3d8b68a0902b52e7d053244700ae43))
* **dispatch:** callOnce caches a session per role and handler, so a handler of a role reaches only a peer found for that handler and never one another handler of the same role was found on ([84b0fdc](https://github.com/bbmumford/loom/commit/84b0fdc5f3796806f32329da60439267bb8f3322))
* **dispatch:** carry the agnostic aether wire (opaque axes, consumer-pinned transport gate) ([58ff7b7](https://github.com/bbmumford/loom/commit/58ff7b70ddbbfaedc43288e335ead1eaab119411))
* **dispatch:** circuits are scoped to capability, node and session generation; pool fills end with their session; request ids are collision-resistant ([2a080f4](https://github.com/bbmumford/loom/commit/2a080f43d16bd0cbcc3c463559ffcfa5f8121218))
* **dispatch:** every attempt settles its own circuit, so a caller's cancellation releases the lease and the no-route path trips ([76c1da7](https://github.com/bbmumford/loom/commit/76c1da700732934c78e6c2049dd8d7155407a1a0))
* **dispatch:** every send entry makes one pre-send check that holds an opaque outbound admission the endpoint spine installs; a refused call is returned as its error and nothing is sent ([359917b](https://github.com/bbmumford/loom/commit/359917b268ba5701f38f6990a74f6c3fa5f44972))
* **dispatch:** keep dynamic stream IDs below the application band and free them after each call ([f01bc09](https://github.com/bbmumford/loom/commit/f01bc0967dc9076952f0dbff2a78486fe543a84e))
* **dispatch:** one call keeps one request id across callOnce's bidi and dynamic-stream attempts ([2924c72](https://github.com/bbmumford/loom/commit/2924c72726606df8d076a867570b56f887a56341))
* **dispatch:** stop stamping a partition value into the request map ([ad1947e](https://github.com/bbmumford/loom/commit/ad1947e7987b467ba225864b94c9cbfa465f1992))
* **dispatch:** the in-process failover caller refuses an undeclared operation class too ([2d6f8da](https://github.com/bbmumford/loom/commit/2d6f8da092c04b85f2dd79f6fba63fd01cca73ef))
* **dispatch:** the session-key comment and test name no product host or axis word, so the naming guard passes ([01d1770](https://github.com/bbmumford/loom/commit/01d1770c63e7c1df237da1c1e6d0a9368c0f70ba))
* each runtime generation owns its delta tracker and persists its watermarks under the data directory ([dee163c](https://github.com/bbmumford/loom/commit/dee163ce5d4beed20b82cf2123baa9a3f770fb4e))
* errors loom dropped are handled, or dropped with the reason in the code ([e79faea](https://github.com/bbmumford/loom/commit/e79faeaa1dca70d4ee16aaba2bc0e68007cff64d))
* finish the node-runtime partition vocabulary ([ba75541](https://github.com/bbmumford/loom/commit/ba75541d7fc4a1f256e061c18e40e3c7e6e92e85))
* finish the transport-manager partition vocabulary ([2d495c7](https://github.com/bbmumford/loom/commit/2d495c79d1890401d6b4c8b15003004ffde0ac13))
* follow swarm's SetPartition and correct partition comments ([870fbd9](https://github.com/bbmumford/loom/commit/870fbd910024d831c644a438b12696a0dc3a2423))
* **gateway:** name the partition key for what it is, not for an owner ([3774faa](https://github.com/bbmumford/loom/commit/3774faa0e91b9311606f0539719e856568aab70d))
* go.mod requires every sibling at a published release, tursoraft v0.1.0 and reach v0.1.0 among them, and Go 1.27.4 ([5e3a97c](https://github.com/bbmumford/loom/commit/5e3a97cb487f460a03142776fe069327400e7625))
* **gossip:** GossipEnvelope and its records carry lowerCamelCase field names, and the version check reads them by those names ([425049e](https://github.com/bbmumford/loom/commit/425049e748dded600d065d1da2300fdaf01a1747))
* **gossip:** state the G4 fallback and stream conditions as they hold ([491ed37](https://github.com/bbmumford/loom/commit/491ed370826602a93b86ddd2486e9506a9e0ea39))
* **gossip:** two compatible codecs preserve a record's signed and merge bytes, bytes without authority gain none, and a reconciliation table is built only in the shape its bytes declare ([d273bcc](https://github.com/bbmumford/loom/commit/d273bcc328cbb629065611147be7287e99bd8a81))
* **handlers:** an outer middleware whose After answers a Before refusal with a failed response of its own keeps the refusal's kind ([868ab77](https://github.com/bbmumford/loom/commit/868ab77cde62b24e761f22f15970fc9e68ffdc16))
* **handlers:** an outer middleware whose After answers a handler's own refusal with a failure of its own keeps the refusal's kind ([02322b1](https://github.com/bbmumford/loom/commit/02322b1f3f20337cc65523a34809cbb1c2a45df7))
* **handlers:** judge a declared Requirement on the mesh registry ([a1ea1ef](https://github.com/bbmumford/loom/commit/a1ea1ef07cf5917e945c9de362c9e139e2b70a71))
* **handlers:** the unknown-scope sentinel has no producer, and the doc says so ([2532eb8](https://github.com/bbmumford/loom/commit/2532eb813eda8d3a07ed6ce80e7b96c0e30047dd))
* **http:** a streamed operation's cursor is its event id, a reconnect's Last-Event-ID resumes it, and a silent stream keeps alive ([5a9e873](https://github.com/bbmumford/loom/commit/5a9e873cc7f964dd315906db74ccb9361449eba5))
* **http:** an operation that declares a handler stream is served by name over HTTP as server-sent events ([a5408ce](https://github.com/bbmumford/loom/commit/a5408ce0725bdd8a269d2cb9e76f7ac9ec51b5f8))
* InitSwarm always wires a trust gate: the zero SwarmTrustMode enforces, and a mode naming no gate is refused ([f1e9632](https://github.com/bbmumford/loom/commit/f1e9632ac5354b34328619799dad5ba21b798a03))
* **journal:** state that a full subscriber buffer skips the live send ([7182f2d](https://github.com/bbmumford/loom/commit/7182f2df8d57562e61a8ad647a6998e859ae1cab))
* LADRecord and AuthenticatedPrincipal name the partition partitionId ([53ffdfa](https://github.com/bbmumford/loom/commit/53ffdfa271f5e467b4fd4c87a9b6e2844bd19e63))
* loom requires aether v0.1.0 and fixed x/net, x/text and grpc, so no known vulnerability is reachable ([f15d2e9](https://github.com/bbmumford/loom/commit/f15d2e9ee782b7235ab2111ad04f673249f19400))
* make the rpc/scope core project-agnostic ([5746f4b](https://github.com/bbmumford/loom/commit/5746f4bd8aa314b93435e2dae6ddf53af7ab5408))
* **manager:** refuse an empty partition ID at registration ([1c6a3cd](https://github.com/bbmumford/loom/commit/1c6a3cd79c9cae1b4ab058cdcf889bde722891d3))
* mesh sessions negotiate the gossip codec, the reconciliation profile and the stream registry, and gossip runs under what they chose ([188e530](https://github.com/bbmumford/loom/commit/188e530cb660b1e5d6474d9b5f18f8b5f0d42e84))
* move tursogo to v0.8.4, its stable release ([5284936](https://github.com/bbmumford/loom/commit/52849365e80ee10af55224d45d899818aa9c207f))
* name the node package by its loom path ([b9a485e](https://github.com/bbmumford/loom/commit/b9a485e07c1a9e0cc89ef1f1d20aa63bce7a4614))
* name the session accept loop and HTTP injector for what they carry ([bfd6f6e](https://github.com/bbmumford/loom/commit/bfd6f6e901f6cf641479a10242970663c684b807))
* neutralize scope naming — canonical ScopeTag type; partition-named internals ([34d7056](https://github.com/bbmumford/loom/commit/34d7056366f7b474745533e9734193008786ed84))
* node, node/handlers, pkg/dispatch, pkg/rpc/http: a serving node's refusal of the principal its caller sent, and the authenticated pipeline's refusal of a call's execution auth, are refusals of the caller, so the HTTP bridge proxying the call answers 403 ([0f8577c](https://github.com/bbmumford/loom/commit/0f8577cf2aa93bf66279fe80b44f0c687df0523d))
* node, pkg/dispatch, pkg/rpc, core/streams: a handler stream reaches a StreamHandler on one named node across the mesh, its open frame's principal judged as an RPC's is ([cc99051](https://github.com/bbmumford/loom/commit/cc99051a1e764d0723afb9beeb13571d374606db))
* **node:** a backoff hint needs a live deadline, and only a peer with a live path is backed off ([741120b](https://github.com/bbmumford/loom/commit/741120b03667c0e18ed98e113c33092922283a01))
* **node:** a forwarded hop needs its share of the session's default call deadline for the hops the request may still take, so a call given 5 s takes a relayed path, and one with less than that share is still refused before the send ([d2970b5](https://github.com/bbmumford/loom/commit/d2970b56bd0291d87856c7aa338b0b87c90b88cd))
* **node:** a joiner's swarm probe and fresh record go out once its swarm stream is in place on both ends of the session, so the seed takes the record by eager push and passes it on to its other peers within the gossip interval ([560c27a](https://github.com/bbmumford/loom/commit/560c27a4c7b5ed6c906c9417a55c1c2270d8ed75))
* **node:** a mesh session's keepalive holds a run of unanswered probes to the plan read after the latest one failed, so a standby that dies during the primary's probe leaves the no-standby Strikes ([23a18e9](https://github.com/bbmumford/loom/commit/23a18e9305e80a0f03f4cfd3a33de259b8ef43d0))
* **node:** a mesh session's keepalive is its peer's multipath manager's one prober, reads the plan with the peer's standby path, and a dying standby leaves the primary and dispatch as they are ([3383ecc](https://github.com/bbmumford/loom/commit/3383ecc1510354fc08e811830aa26e75b42b33f4))
* **node:** a node holding the mesh's partition beside others joins its seeds and advertises its dials under the mesh's partition ([724454f](https://github.com/bbmumford/loom/commit/724454ffbd70a69b9f9ae6f0b2f5fad011a69f19))
* **node:** a peer's run of backoff hints holds extra paths back for at most one hint's lifetime ([e1dbf39](https://github.com/bbmumford/loom/commit/e1dbf395c6fe17e7703b5910e3edd1cd3bfc5c14))
* **node:** a request that reaches a server past its deadline is refused typed, not as handler text ([98bcb24](https://github.com/bbmumford/loom/commit/98bcb244779826218a80e6cd2a7437b3a033d856))
* **node:** a seed's /mesh/vl1 join proves the network key of the partition it names on both sides, whatever the anchor verifier answers, and binds the seed session to that partition, so a principal-bearing call over it is judged instead of refused ([3d9743b](https://github.com/bbmumford/loom/commit/3d9743b221f04ee8c28fb9e9cffa172c715d307b))
* **node:** a session's bidi and its dynamic streams serve each request under the transport partition the session's handshake bound, so a principal a peer sends between nodes is judged by the consumer's admitter instead of refused for want of a partition ([13ea212](https://github.com/bbmumford/loom/commit/13ea212015254cdf3204a3a69ef5b947d645b659))
* **node:** AcceptMeshConnection installs no per-frame key and states that a mesh session's frames travel under its transport's encryption ([b8a1742](https://github.com/bbmumford/loom/commit/b8a1742b1da22fd644cfb0cdac3959cbfa6a3676))
* **node:** admit a mesh principal through a required consumer admitter ([f4abd69](https://github.com/bbmumford/loom/commit/f4abd69af4d045495f23c407128848ed7709e7b5))
* **node:** carry tursoraft's Raft clusters over the endpoint mesh on stream 101 ([66431ac](https://github.com/bbmumford/loom/commit/66431acf21c14a69111606f9fcf928ddc0523eb4))
* **node:** count which identity path each request took ([c391144](https://github.com/bbmumford/loom/commit/c3911445f1bc2515ff8737f9db30734e06d3b38c))
* **node:** DefaultAuthValidator — let a consumer SAY it wants the loom-local gate ([75d3473](https://github.com/bbmumford/loom/commit/75d347392938986fbf879b996d40a21e6b72193d))
* **node:** fan session events out to every subscriber; name the swarm and meshdb stream ids ([c1457d8](https://github.com/bbmumford/loom/commit/c1457d8f99e327c276817307dd3c61d54bcb8cc7))
* **node:** findNodeForRole returns a peer for a handler only when the peer advertises it, so a handler no peer advertises leaves on a forwarding session and is never targeted at another peer of its role ([f332f83](https://github.com/bbmumford/loom/commit/f332f83c3740c72a5122892e54e73dd0d25b3007))
* **node:** InitSwarm's liveness-attestation comments state the code they describe ([4b30ece](https://github.com/bbmumford/loom/commit/4b30ece21e7b8a56a603f1ee1092d5432ee5549a))
* **node:** keepalive on aether's plan, TLS dial refuses an unproved seed id, gRPC dial sessions stated ([095e9e8](https://github.com/bbmumford/loom/commit/095e9e869a25aa668c082a17eb201926a8178181))
* **node:** name the compose admission key a partition, not an owner ([6d33bf7](https://github.com/bbmumford/loom/commit/6d33bf7236380951d84acfde343bc3b0797a00c0))
* **node:** neutral WithTransportPartition/TransportPartitionFromContext; tenant names delegate ([038988c](https://github.com/bbmumford/loom/commit/038988ccf9130fbb7a4b228bce6066dfc8f169e7))
* **node:** never let a leftover slot's withdrawal follow this process's publish ([1fb2b40](https://github.com/bbmumford/loom/commit/1fb2b40ed066353f0e861845cf249e8e81cdf6e9))
* **node:** pin swarm's session subscription against the SetSessionHook slot and a nil subscriber ([20488ca](https://github.com/bbmumford/loom/commit/20488ca180a5b50caf8f2ecfbeed8fbe2c61dd09))
* **node:** rebind the mesh database channel to the session the manager keeps ([cc9daec](https://github.com/bbmumford/loom/commit/cc9daec1562fb3e7c9456e11725dec0fa8acc7a6))
* **node:** RPC wrappers expose WithRequirement/Requirement — mesh two-arm usable end-to-end ([1fd87be](https://github.com/bbmumford/loom/commit/1fd87be6d3e00737585d243f333a16f7263fb530))
* **node:** Shutdown waits for the delta tracker's last watermark save ([376b60c](https://github.com/bbmumford/loom/commit/376b60c203996ac437a17bcad55be2dd47b93226))
* **node:** state the chain rung and depth rules role takeover runs by ([2a34c5c](https://github.com/bbmumford/loom/commit/2a34c5c14f838f5be1ae49ba3c63601d9c17b771))
* **node:** state the unmeasured-RTT ranking rule in the address sort comment ([1ec1ccc](https://github.com/bbmumford/loom/commit/1ec1ccc276f351c218d3ceaf15008a32744f49a2))
* **node:** the dedup key's comments say why it cannot rest on unique ids, as ids are minted today ([b17fce9](https://github.com/bbmumford/loom/commit/b17fce9f5a83371aeeacd802c1b8c44387f820c2))
* **node:** the depth fallback and the HLC tie-break comments say what the code does, not that depth bounds the rung ([0d5c576](https://github.com/bbmumford/loom/commit/0d5c576f11e835115217187b821fd8ae0cabb020))
* **node:** the mesh database stream's comment gives the reason its writes carry their own timer ([7fa8a17](https://github.com/bbmumford/loom/commit/7fa8a17280b45e4ef5f6f539b8ba1d8dd9435e65))
* **node:** the peer record advertises only the handlers this node executes ([a364010](https://github.com/bbmumford/loom/commit/a3640108fa6a8bd6288d67cdc75385100ef25359))
* **node:** the resume comment lists the callers of DialAndAcceptMesh and names the two dial sites that never reach it ([958cec4](https://github.com/bbmumford/loom/commit/958cec47a1aea48f0d5c8e19a02e194c1277347a))
* **node:** the session health monitor sends no PING and keeps no missed-ping verdict, a peer's dead path waits its own keepalive plan's Interval, and a test drives AcceptMeshConnection's cleanup for a dying standby ([fb85a4a](https://github.com/bbmumford/loom/commit/fb85a4ae88382923fe89193a9ec7306bf4012d48))
* **node:** word the partition transport config for the Partitions field ([bbe6e42](https://github.com/bbmumford/loom/commit/bbe6e42c6f083897cdb80f36c04e047dcb1ed502))
* one journal entry bound on every path: Append refuses an entry no reader would read, and every reader bounds a stated length before allocating ([525af43](https://github.com/bbmumford/loom/commit/525af431bb7d0cc1b0cf3032af623d03886e1a81))
* one reading of a dispatch result, a handler that answers nothing fails, and no caller reads a response that is not there ([13a5163](https://github.com/bbmumford/loom/commit/13a5163c0ab8072138381a278cf0d26a02bc4894))
* one refusal recorder at the check point, called for every refusal before it returns ([7dc4539](https://github.com/bbmumford/loom/commit/7dc453919c8bc712189d72c6215bc49cc99eb4cd))
* one versioned registry assigns every well-known stream id, and the dispatch allocator reads its band ([71ca78b](https://github.com/bbmumford/loom/commit/71ca78bcd58a0e3d2ee1902576d1dcc14588d035))
* partitions, names and protos carry no tenant, org or product words; a shared transport dials under the target's partition ([20cb7fd](https://github.com/bbmumford/loom/commit/20cb7fd507976fbf56236e5fc39df3772f1c68c6))
* pkg/dispatch, pkg/rpc, pkg/rpc/http, node: a handler's refusal of its caller crosses the mesh as a refusal, and the HTTP bridge proxying the call answers it 403, as it answers the same refusal in its own process ([a763ee3](https://github.com/bbmumford/loom/commit/a763ee39d3050017077ba352aea1472f748b002f))
* **ports:** RoleAdvertPartition names the bucket role and member records sit in ([310602f](https://github.com/bbmumford/loom/commit/310602f1b1c7f5b5a9dde373b542b733cb3a327f))
* **ports:** say what wrapping an AuthValidator costs ([baa3f41](https://github.com/bbmumford/loom/commit/baa3f413211dfd03c4beacca02267c172812cad8))
* require golang.org/x/net v0.55.0, the first x/net that grpc v1.82.1 compiles against under Go 1.27 ([7fdd449](https://github.com/bbmumford/loom/commit/7fdd449156317f3c9a22d9c5c56198d97cd736ac))
* **rpc:** a webhook handler reached over the mesh verifies its signature before it runs ([810bbae](https://github.com/bbmumford/loom/commit/810bbae114625411396a06f6f8fa54b5156d918f))
* **rpc:** carry caller identity across the mesh only as the sealed principal ([e211722](https://github.com/bbmumford/loom/commit/e211722c3a8fdd3bab66a3a3a8f0b594c74f851e))
* **rpc:** Coded, a handler refusal carrying its 4xx status and wire code, which the HTTP bridge answers with both ([d2df48f](https://github.com/bbmumford/loom/commit/d2df48fdc917176d1c61f21acdf7913127d6482b))
* **rpc:** OpenNodeStream lives in its own file, so call.go is what it was before an earlier commit ([0347ff0](https://github.com/bbmumford/loom/commit/0347ff09c032aa92e30189652d0a9471afaf6036))
* **rpc:** pin the mesh two-arm invariant — registryShim must omit Requirement ([9a8b3b9](https://github.com/bbmumford/loom/commit/9a8b3b9a5d8824b8c248299a1dea023e7eb6dca7))
* **rpc:** read a handler's Func and signature once, so a cleared signature cannot slip between the test and the call ([8f9f817](https://github.com/bbmumford/loom/commit/8f9f817f2c1b7c629f65b2b9c89254f13b663875))
* **rpc:** the registry shim refuses a handler with no Func instead of calling it ([421a819](https://github.com/bbmumford/loom/commit/421a8197775fe8dda6be8bc80e7e482c0b381d71))
* **rpc:** two-arm EnforceScope op-seam (variadic authz, non-breaking) ([bbfaac5](https://github.com/bbmumford/loom/commit/bbfaac5b60b382cf4de5a84c25084840eaf21fae))
* **scope:** judge every presence tier on the partition, not an axis ([5614ad3](https://github.com/bbmumford/loom/commit/5614ad3add41f39e3692803c4054d280eba47f87))
* **scope:** make IsDeclared taxonomy-agnostic — admit any non-sentinel tag ([ec7a1f4](https://github.com/bbmumford/loom/commit/ec7a1f47f630331c02dbc7e1d002d0628ba03ed5))
* **scope:** name the scope tags by what must be present, not by an identity level ([54f0ac3](https://github.com/bbmumford/loom/commit/54f0ac3a5f50e86958f0e7802522dfc11baab6f3))
* **scope:** neutral Partition/WithPartition API; OwnerScope/WithOwner deprecated aliases ([b216b9f](https://github.com/bbmumford/loom/commit/b216b9fa17e13ca8c54b85a6ba8c02ad847b614d))
* **scope:** neutralize the wire axis-name vocabulary (transport-relationship names) ([5f0dc57](https://github.com/bbmumford/loom/commit/5f0dc576b92a6e5e4aaeb360001a0b66e9613ab4))
* **scope:** the unknown sentinel described a producer that does not exist ([53386d9](https://github.com/bbmumford/loom/commit/53386d9e731c9620c3512844ef9383db58000bba))
* **scope:** two-arm cap arm reads the existing AuthenticatedPrincipal grants (no new field) ([79fc5cf](https://github.com/bbmumford/loom/commit/79fc5cf6114ffaf470419ee69b2f04ff8db8db93))
* **scope:** two-arm scope-authority policy ([b4c2784](https://github.com/bbmumford/loom/commit/b4c2784e021f07f961cae570e730ae8b314862a9))
* **scope:** validating identity constructor + fail-closed, coherent snapshot stampers ([b6d0896](https://github.com/bbmumford/loom/commit/b6d0896485772799b6c1e263d3153d7fc09013d9))
* SetTags(nil) in the debug package clears the tag override, so DEBUG governs again ([f10d003](https://github.com/bbmumford/loom/commit/f10d003bb918d425bfe26696d1d39dc2068c184a))
* **streams:** name the side that opens each stream band, and the entry an ID is assigned to ([a39c0cd](https://github.com/bbmumford/loom/commit/a39c0cd610518c4143da907499fc26fee4e7c2b3))
* **streams:** stream 702 is the worker crossing's dispatch arm, opened by the worker, and the registry's version moves to 2 ([c01c4ed](https://github.com/bbmumford/loom/commit/c01c4edb422691760dd3fea0a2a8d43a39d0204d))
* **streams:** stream 703 is the worker's call channel, opened by the worker, and the registry's version moves to 3 ([c8274b3](https://github.com/bbmumford/loom/commit/c8274b3e2203bbb1fed3950090f76f6a0cfa9c01))
* **streams:** StreamPlatformCall's comment says the worker's meshwire opens 703, workeraccept claims it by id, and both ends hold it for the session's life ([d6a682b](https://github.com/bbmumford/loom/commit/d6a682b5eb74eec3a51cd1e3ed91c5b1d3b90bf0))
* sweep the internal partition identifiers and their prose ([332ca17](https://github.com/bbmumford/loom/commit/332ca175174c4fb00146b1c4ea27528105ac9f8b))
* take the identity levels out of the wire vocabulary and the validator seam ([b343fde](https://github.com/bbmumford/loom/commit/b343fde7abc3d942dc1417fcb7f8f9c4a0f07997))
* **task:** an offer collects bids for a window and a pluggable award rule decides over all of them, answering the winner, the rule, the candidates and the ambiguity ([ebcf086](https://github.com/bbmumford/loom/commit/ebcf086de82e3b6ea3e31a4ea3a1e546b3dbe706))
* **task:** name a task's partition Partition; drop unread partition stamps ([e13a61a](https://github.com/bbmumford/loom/commit/e13a61a54998ede22e80404cc5282beef3041692))
* **task:** the gateway drives every admission, award, lease version and outcome through a store, with a takeover window and a waiting sweep ([7916ddc](https://github.com/bbmumford/loom/commit/7916ddc73969f45037b5311ea5372631700ec86e))
* the advert-disagreement refusal's comment names the split that rebuilds it at the origin, and the live directory's comments say when it is nil ([bc13dab](https://github.com/bbmumford/loom/commit/bc13dab62c2c52b675820d11cc0cb144472872b3))
* the bootstrap and snapshot rate limit keys on the client address weft.DefaultClientIP proves, not on a caller-written X-Forwarded-For, so rotating that header can no longer fill the limiter and lock new joiners out ([3ed3cd4](https://github.com/bbmumford/loom/commit/3ed3cd4826a3a33eab607405a7c0ff4f4ee26df0))
* the forwarder gates every request on its class floor and never extends the caller's deadline ([5c62377](https://github.com/bbmumford/loom/commit/5c623774938e6f490be17d1276ccfea443f666d7))
* the ledger-to-cache Synchronizer streams again from its watermark after any end but the ledger's close ([a77df80](https://github.com/bbmumford/loom/commit/a77df80a1692fe775c6b8d23c680927fa044e0f8))
* the origin dispatcher holds a call to its class floor, and no node runs an undeclared class ([23cbecb](https://github.com/bbmumford/loom/commit/23cbecbb2da8816982d60285bcc8e86be67bdf29))
* the signing ledger signs a record after the ledger numbers it, so a published record verifies with the Seq it is stored under ([6344a34](https://github.com/bbmumford/loom/commit/6344a34deb262af68d6e87c597373ed2d687a151))
* the sticky stuck-path memory is bounded in entries, bytes and lifetime ([255974d](https://github.com/bbmumford/loom/commit/255974dc1ef0ed37211ce302eb61cc558a3e1403))
* the swarm trust gate authorizes against a supplied policy that admits route adverts and entitled role topics ([40d53b8](https://github.com/bbmumford/loom/commit/40d53b8a9a2e7f714d24be6c2409f6214ec8fe80))


### Reverts

* Revert the mesh two-arm — inert, and the wrong direction ([faf4b58](https://github.com/bbmumford/loom/commit/faf4b58d031b84786c50afa02609bddf6723f204))


### Code Refactoring

* the runtime's discovery layers are reach's discovery types ([74333c5](https://github.com/bbmumford/loom/commit/74333c5e3fa87eefb6c5d1fbab527fb943e346c3))
