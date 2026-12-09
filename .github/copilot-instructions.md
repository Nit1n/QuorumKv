# Code Change Workflow

For every task that changes project code:

1. Before editing, invoke the `Planner` custom agent with the request and relevant repository context. Use its bounded plan to guide implementation; do not make code changes before receiving the plan.
2. Implement the change, following the plan unless repository evidence requires a small adjustment. Explain any material deviation.
3. After implementation, invoke the `Documentation` custom agent for changes that affect server behavior, architecture, protocol, or build/collaboration guidance. It should update the technical server guide where warranted and keep README changes limited to essential user or contributor information.
4. Invoke the `Reviewer` custom agent to review the changed code, tests, and documentation for correctness, clarity, readability, concision, and unnecessary complexity. Address actionable findings.
5. Invoke the `Tester` custom agent after review to run all tests related to the change and identify worthwhile missing test cases. Add any necessary tests, then rerun the affected tests.
6. In the final response, summarize the changes, report review findings addressed, list tests run and their results, and note any suggested tests that were not added.

Keep the workflow proportional: use focused tests for isolated changes and the full test suite when the impact is broad or the relevant coverage is unclear. Do not delegate documentation-only or question-only tasks to this workflow.
