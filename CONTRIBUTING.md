# How to contribute

We'd love to accept your patches and contributions to this project.

## Contribution process

### Code reviews

All submissions, including submissions by project members, require review. We
use GitHub pull requests for this purpose. Consult
[GitHub Help](https://help.github.com/articles/about-pull-requests/) for more
information on using pull requests.

### Issues come first

Every pull request must fix an issue that is assigned to its author. A pull
request without `Fixes #<issue number>` in its description, or from an author
who is not assigned to that issue, is closed automatically. It reopens by
itself once the issue is assigned to the author, so do not open a new one.
Maintainers and bots are exempt.

How an issue gets assigned:

- **Bug reports** are triaged by an automated assistant. It checks the report
  against the A2A specification, tries to reproduce it, and posts the result
  with a suggested fix.
  - If the bug is confirmed and you ticked "I want to contribute the fix" in
    the bug report, the issue is assigned to you.
  - Otherwise anyone can take a confirmed bug by commenting `/claim` on it.
  - A claim lapses if no pull request is opened within 7 days. The issue is
    then unassigned and can be claimed again.
  - If the bug is not confirmed, the issue is labeled `status:pending closure`
    and closed after 7 days. Comment `/challenge <explanation>` to have the
    triage run again with your explanation.
- **Feature requests** are assigned by maintainers.

Pull requests are reviewed by an automated reviewer first. Address its comments
by pushing a fix or by replying, then comment `/review` (a review also starts
by itself after your last push). When no comments are left open, the pull
request is labeled `status:ready for review` for a maintainer.

### Contributor Guide

You may follow these steps to contribute:

1. **Fork the official repository.** This will create a copy of the official repository in your own account.
2. **Sync the branches.** This will ensure that your copy of the repository is up-to-date with the latest changes from the official repository.
3. **Work on your forked repository's feature branch.** This is where you will make your changes to the code.
4. **Commit your updates on your forked repository's feature branch.** This will save your changes to your copy of the repository.
5. **Submit a pull request to the official repository's main branch.** This will request that your changes be merged into the official repository.
6. **Resolve any linting errors.** This will ensure that your changes are formatted correctly.

Here are some additional things to keep in mind during the process:

- **Test your changes.** Before you submit a pull request, make sure that your changes work as expected.
- **Be patient.** It may take some time for your pull request to be reviewed and merged.
