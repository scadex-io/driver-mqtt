# MQTT Driver

> Published at https://github.com/scadex-io/driver-mqtt as a read-only mirror. Questions and bug reports are welcome in its issues; pull requests are not taken there.

`io.scadex.driver.mqtt` 1.0.0: a module for the Scadex gateway. MQTT brokers: `mqtt`, `mqtts`, `ws`, and `wss` URLs, with optional credentials. Built on MQTTnet.

| | |
| --- | --- |
| Licence | Apache-2.0: see `LICENSE` and `NOTICE` |
| Module contract | `sdkVersion` 1.5: loads on a gateway with the same major and the same or a newer minor |
| Needs a licence grant | yes: it is in the `core` bundle (`bundle` in `module.json`), so a licence that names `core` covers it, and so does the trial |

## How it is used

A gateway loads a module from a folder holding its published files, `module.json` and `LICENSE`. The gateway's own repository (`platform`) carries
this repository as a git submodule at `modules/mqtt`, builds it into the image and runs the tests that exercise it. See the gateway's
`modules/README.md` for what a module is and how to install one at run time.

## Build it on its own

```bash
# the module contract comes from the Scadex.Sdk package; point restore at the feed that has it
dotnet build -p:RestoreAdditionalProjectSources=<feed-url-or-folder>
dotnet publish --configuration Release --output out/io.scadex.driver.mqtt      # out/io.scadex.driver.mqtt is a drop-in module folder
```

Inside a `platform` checkout there is a `../../sdk` folder, and the build uses that source instead of a package. `Directory.Packages.props` keeps
this module's package versions; they are copied from the gateway's, so keep them in step when either changes.

## Test it on its own

```bash
dotnet test tests/Scadex.Modules.Mqtt.Tests        # an MQTT broker in the test process, no gateway, no network
```

The tests build the module the way a gateway would load it (against the module contract only) and run the driver's link against a small MQTT
broker that lives in the test process (it speaks 3.1.1 and 5.0, keeps retained messages, can refuse a login or hang up on every client). They
cover the payload conversion, the topic rules, the connection settings and their secrets, the link's state machine and the module's routes.
`tests/Directory.Build.targets` copies the contract beside the tests, which the module's own build leaves out because a gateway supplies it.
What goes through the gateway itself (sign-in, the module's routes behind the policies, the password sealed in the gateway's database, the
dashboard) is tested in the gateway's repository.

## Before this repository is made public

Its history was carved out of the gateway's repository and its commit messages mention the gateway. Read the history for anything that is not
meant to be public (secrets, internal names, customer names) and put real licence terms in `LICENSE` and `module.json`.

## Licence

Apache License 2.0: see `LICENSE` and `NOTICE`. Copyright 2026 scadex.io.
