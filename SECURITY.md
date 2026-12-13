# Security Policy

## Supported versions

`main` is where fixes land. Pre-1.0; pin a commit and read the diff before
moving.

## Reporting a vulnerability

**Email: security@xogtatech.com** (PGP available on request).

Please do not open a public issue for anything exploitable. We aim to
acknowledge within 3 business days and to publish a fix within 90 days,
sooner for something being exploited. Reporters are credited unless they ask
not to be.

There is no bug bounty.

## What counts here

mainframeconv reads untrusted bytes and writes them somewhere durable, and it
holds credentials to do the writing. Both halves matter.

**Decoding.** Every input came from elsewhere: a copybook written by a third
party, an unload file transferred from a system nobody here controls. Reading
past a buffer because a length field said to, allocating a terabyte because a
copybook asked, or — worst — returning a wrong value with no error, are all
security defects here. A packed-decimal sign read backwards becomes a credit
where there was a debit, and nothing downstream can tell.

**Credentials and sinks.** S3, ADLS and HDFS credentials must never reach a
log, an error message, or a manifest. A path that escapes its configured
prefix, or a sink that writes outside the bucket it was pointed at, is in
scope even without a crash.

Out of scope: vulnerabilities in the AWS, Azure, HDFS or Arrow SDKs — report
those upstream and we will take the fixed version. A copybook that describes
your data incorrectly is a correctness problem, not a vulnerability.

## Supply chain

Fourteen direct dependencies, all permissive, listed with versions in
THIRD_PARTY_NOTICES.md. The decoding itself has none: it is clean-room Go
written from the COBOL and EBCDIC specifications, which is deliberate — a
mainframe decoder sits in front of the most sensitive data an organisation
has, and the chain in front of it should be short enough to read.
