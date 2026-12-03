# Licensing and corresponding source

The first-party SDK, bindings, and server in this development version are
licensed under [GNU AGPL v3.0 only](../../LICENSE). Git revisions previously
distributed under Apache-2.0, including `9215c6e`, keep those grants. See the
[notice](../../NOTICE) and [preserved Apache license](../../LICENSES/Apache-2.0.txt).

The W0 provenance review found one Git author across four commits through
`9215c6e`, no submodules, and no separate contributor agreement or tracked
vendor notices. The repository owner separately confirmed authority over
the first-party SDK and binding code on 2026-12-03. Subsequent third-party
code and contributions need their own provenance review.

The baseline inventory covered 184 crates.io dependencies. The integrated
`cargo metadata --offline --locked --format-version 1 --all-features`
inventory covers 262 external packages, all with declared licenses.
Prepare a separate notice inventory for each selected release artifact and
target. Include applicable license texts and attribution from bundled
SQLite, `ring`, Unicode data, root certificate data, and new server and
analysis components. Package declarations alone do not verify what an
artifact ships.

Before distributing an application that links or incorporates the SDK, review
whether the combined work must be distributed under AGPL. A proprietary
distribution may need a separately approved license. See [GNU AGPL v3,
sections 4–6 and 13](../../LICENSE).

For a modified server version that users interact with over a network,
section 13 requires a prominent opportunity for those users to receive the
Corresponding Source at no charge. Provide the exact deployed revision and
complete matching source, including scripts required to build and install it.
Make the offer visible to browser users and discoverable to API clients.
Distributions of source and executable artifacts also need to follow the
conditions in sections 4–6. Keep the public source archive separate from
telemetry, credentials, runtime configuration, and customer data.
