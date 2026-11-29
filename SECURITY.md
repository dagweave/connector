# Security

## Reporting a vulnerability

Email **security@dagweave.com**. Please do not open a public issue for anything exploitable.
Tell us what you did, what happened, and what you think it gets an attacker; a request or a
short script beats a description. You will get an acknowledgement, and we will tell you when
it is fixed.

## What counts

The connector runs in your cluster with the permissions its Helm chart grants, and holds the
keypair that identifies it to your Dagweave server. A way to get more than those permissions, to
read or reuse that key, or to make the connector act for someone it should not is a
security report. So is a vulnerable dependency in an image built from this repo.

A vulnerability in Argo Workflows itself belongs with the Argo project.
