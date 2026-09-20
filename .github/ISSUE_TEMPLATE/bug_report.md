---
name: Bug report
about: Report a reproducible problem with Relay
title: ''
---

Report security issues and customer incidents privately. Use synthetic data.
Remove identifiers, credentials, connection strings, journal rows and trace links.

## Steps to reproduce

Include a small workflow and the commands to run it. Mention any restart,
timeout or duplicate delivery.

## Expected and actual results

Include the run state, error code and how often the problem occurs.

## Environment

- Relay version or commit, Go version, OS and architecture
- Adapter versions, journal, transport and worker count
- Concurrency, limits and items per workflow

For performance issues, include the baseline, input size, repetitions,
elapsed time, CPU time and peak RSS with units. Specify which processes
you measured and when.
