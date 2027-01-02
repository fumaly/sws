# Autobahn|Testsuite results

SWS is tested against [Autobahn|Testsuite](https://github.com/crossbario/autobahn-testsuite)
in both directions, with `permessage-deflate` disabled and enabled. Every
case of the 517-case suite was executed; there are **no failed or errored
cases in any of the four runs**. The reports below were produced with
AutobahnTestSuite 0.8.2 (Autobahn 0.10.9); CI runs the same four cases with
the `crossbario/autobahn-testsuite:25.10.1` image (AutobahnTestSuite
25.10.1 on Autobahn 0.10.9, the same case specs) and gives the same counts.

## Results (SWS 0.1.0)

| Run | Role of SWS | `permessage-deflate` | OK | NON-STRICT | INFORMATIONAL | UNIMPLEMENTED | Failed |
|---|---|---|---|---|---|---|---|
| [servers](reports/servers/index.json) | server | off | 296 | 2 | 3 | 216 | 0 |
| [servers-deflate](reports/servers-deflate/index.json) | server | on | 512 | 2 | 3 | 0 | 0 |
| [clients](reports/clients/index.json) | client | off | 296 | 2 | 3 | 216 | 0 |
| [clients-deflate](reports/clients-deflate/index.json) | client | offered | 512 | 2 | 3 | 0 | 0 |

The per-case reports (`index.json`) and the machine readable summaries
(`summary.json`) of these exact runs are in `reports/`. They were produced
on 2027-01-01 on x86_64 Linux (glibc 2.41) with Node.js 24.24.0 and the
release build of the `linux-x64-gnu` addon (Rust 1.101.0) containing every
change of the 0.1.0 release; the suite was repeated after the final engine
changes, and four earlier runs during development gave the same counts.

Notes on the table:

- "UNIMPLEMENTED" (216 cases, sections 12 and 13) is what Autobahn reports
  when the extension is disabled on both sides: those cases only exist for
  compressed connections. With compression enabled every one of them passes.
- In the `clients-deflate` run the SWS client offers `permessage-deflate`
  and the fuzzing server accepts it (the 101 response carries
  `Sec-WebSocket-Extensions: permessage-deflate`), so sections 12 and 13
  exercise compressed frames in the client role. Compression in the server
  role is covered by the `servers-deflate` run and by the interop tests
  against `ws` (see [../docs/COMPATIBILITY.md](../docs/COMPATIBILITY.md)).
- The same five cases are not "OK" in every run:
  - **6.4.3, 6.4.4 (NON-STRICT)**: a text message is sent in three chops,
    the second of which starts an invalid UTF-8 sequence. Strict behaviour
    is to fail the connection as soon as that chop arrives. SWS validates
    a frame once it is complete, so it fails the connection with 1007 when
    the whole message has arrived; Autobahn records this as non-strict.
  - **7.1.6, 7.13.1, 7.13.2 (INFORMATIONAL)**: Autobahn marks these as
    implementation defined. 7.1.6 sends a 256 KiB message immediately
    followed by a close frame and a ping; 7.13.1 and 7.13.2 send close
    frames with the codes 5000 and 65536, which the specification leaves
    undefined. SWS answers the invalid close codes with 1002.

## Fragment limit

Cases 9.3.1, 9.3.2, 9.4.1 and 9.4.2 send one message in 16,385 fragments.
SWS's default `maxFragments` is therefore 1,000,000 (bounded, but far above
anything a legitimate client sends), and these cases pass. `ws` 8.23.4 with
its default of 16,384 fragments rejects them: its receiver throws
`WS_ERR_TOO_MANY_BUFFERED_PARTS` ("Too many message fragments") on case
9.3.1, and an echo server without an `error` listener exits because of it.
If you lower `maxFragments` in SWS, those cases fail the same way, which is
why 16,384 is not the default.

## Reproducing

The CI workflow runs the official
`crossbario/autobahn-testsuite:25.10.1` image, which contains `wstest`.
Alternatively install `autobahntestsuite==0.8.2` into a Python 2.7
environment (`pip install autobahntestsuite==0.8.2`), the version the
reports in `reports/` were made with. With a built addon in the package root:

```sh
npm run build:release
WSTEST=/path/to/wstest npm run autobahn        # all four runs
WSTEST=/path/to/wstest bash autobahn/run.sh server   # SWS as server only
WSTEST=/path/to/wstest bash autobahn/run.sh client   # SWS as client only
```

Each run prints a summary and writes it to `autobahn/reports/<run>/`;
`autobahn/summarize.js` exits with a non-zero status if any case failed.
Port 9001 is used for the SWS server, ports 9099 and 8080 for the fuzzing
server and its web interface.

CI runs each of the four suites as its own job through `autobahn/ci.sh`,
which starts the testee (or the fuzzing server) for that suite, waits for it
to come up, and always shuts it down again:

```sh
bash autobahn/ci.sh server 0    # fuzzing client against the SWS server, no deflate
bash autobahn/ci.sh server 1    # fuzzing client against the SWS server, deflate
bash autobahn/ci.sh client 0    # fuzzing server against the SWS client, no deflate
bash autobahn/ci.sh client 1    # fuzzing server against the SWS client, deflate
```

A suite is retried once if the fuzzing container is killed under it (the
hosted runner has killed it for memory part way through the
`permessage-deflate` runs). The retry cannot hide a protocol failure: the
verdict is `autobahn/summarize.js` over the report, which CI runs for each
suite in the job that produced it. A suite whose job lost its runner writes no
report, and `summarize.js` fails that job rather than passing it.
