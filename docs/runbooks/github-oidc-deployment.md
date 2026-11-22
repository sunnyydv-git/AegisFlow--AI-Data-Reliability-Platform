# GitHub Actions to AWS deployment design

**Status:** Design only. The workflow does not currently authenticate to AWS or
deploy resources. The AWS account owner performs the initial identity setup and
approves every deployment.

## Identity and approval boundary

Use GitHub's OIDC identity provider so the repository stores no AWS access keys.
The account owner should create or confirm the AWS IAM OIDC provider for
`https://token.actions.githubusercontent.com`, with audience
`sts.amazonaws.com`, then create a dedicated deployment role for this repository.

Restrict the role trust policy to both the audience and the protected GitHub
Environment subject. For the proposed environment `aws-dev-ap-south-1`, the
subject is:

```text
repo:sunnyydv-git/AegisFlow--AI-Data-Reliability-Platform:environment:aws-dev-ap-south-1
```

Create that GitHub Environment with required reviewers and prevent deployments
from untrusted branches. Do not use a wildcard repository subject or a
repository-wide `sub` claim. The deployment job must declare only the
permissions it needs:

```yaml
permissions:
  contents: read
  id-token: write
```

## Deployment workflow shape

The workflow should be separate from `.github/workflows/ci.yml` and require
`workflow_dispatch` on `main`. A protected environment approval is required
before a job requests an OIDC token. Use `aws-actions/configure-aws-credentials`
with the role ARN stored as a GitHub Environment variable, the fixed region
`ap-south-1`, and a short role session. Never configure long-lived AWS keys.

Before assuming the role, run the same Python checks and AWS-definition
validator as CI, and package the Glue libraries. Deployment should be split
into reviewable steps:

1. Upload versioned Glue driver/library and Lambda package artifacts to an
   existing private artifact bucket. Scope S3 writes to the project artifact
   prefix.
2. Create CloudFormation change sets for the Glue, orchestration/monitoring,
   and optional streaming stacks. Pass existing bucket, role, artifact, and
   output locations as parameters; do not create a data bucket by default.
3. Display the change-set summary and require an operator to review it before
   execution. Do not automatically apply changesets from a push or pull
   request.
4. Run bounded smoke checks only after an approved change set is applied.
   Resource cleanup remains a separate, explicitly selected operator action.

Keep deployment IAM separate from the Glue and Lambda execution roles. Scope
CloudFormation actions to named AegisFlow stacks where AWS supports resource
scoping. Limit `iam:PassRole` to the pre-created execution roles required by
those stacks. Do not grant the workflow permission to create arbitrary IAM
roles or policies. Split artifact-upload and CloudFormation roles if that
produces narrower policies.

## Required human setup and validation

1. Confirm the AWS account ID and region, then create the OIDC provider and
   restricted IAM trust role in the AWS Console.
2. Create the protected GitHub Environment and store only the deployment role
   ARN as an environment variable. Do not add AWS credentials as secrets.
3. Review the role's CloudFormation, S3 artifact, and `iam:PassRole` permissions
   against the exact stack templates and pre-created execution roles.
4. Test that an approved `main` environment job can assume the role, that a
   pull request or other repository cannot assume it, and that unauthorized
   changeset execution is denied.
5. Start with changeset creation only. Deploy the low-cost batch path first;
   add streaming resources only for a bounded demonstration and follow the
   cleanup steps in `aws-console-handoff.md`.

The current CI workflow remains read-only and does not deploy. No OIDC trust,
deployment role, AWS resource, or deployment workflow has been created or
verified by this repository change.
