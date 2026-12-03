# Integration pull request

Title: **Integrate checkpoint implementation and finalize PORTAL specifications**

Base: `main`. Head: `feat/portal-integration`.

The PORTAL preparation and PeMS checkpoint were developed separately. This branch combines the existing replay/demo/verification code with the project foundation, resolves the README conflict, and preserves the team's 27 task assignments. It defines deterministic revision and prediction identity, publication precedence, weather feasibility and the speed/onset ML specifications.

Validation: 46 lightweight configuration, contract, timing, task and specification tests passed. An earlier run passed 27 PR #4 offline demo/verification tests. Full Kafka/Spark integration was not rerun on this combined commit; MongoDB concurrency and deployment remain implementation work. See [F01 approval](f01-approval.md) and [validation results](../reports/specification-update/validation.txt).

The branch includes the work from PR #4. Reviewers should coordinate its disposition after reviewing this integration; the presence of a PR does not mean the new PORTAL pipeline has been implemented.
