# Compiler contracts and formal proofs

Use this reference for the assessment required by `CODING_STANDARDS.md` (when present) and `.agents/factory/profile.md`, or when a change touches declared interface contracts, proof obligations, or their dependencies. Record the property, the chosen check, and why it adds value. A sentence is enough. Do not add declarations or proofs that only repeat an existing check.

Check the `contracts-and-proofs` role and `Targets and build rules` in `.agents/factory/profile.md` for the exact commands, warning flags, and verifier rules of the repository's toolchain (or `n/a` when the toolchain relies on type-level contracts and property-based laws instead of a separate prover).

## Select the check

- Use a compiler-checked interface declaration when a separately agreed interface should constrain an implementation, such as an API designed before its implementation. Keep behavioral expectations in independent tests or proof contracts. A signature check verifies the contract shape, not the intended runtime result.
- Consider a formal proof for a precise pure invariant, such as an algorithm's bounds relationships or a state transition that must preserve an invariant. Use it when checking all modeled inputs adds value beyond sampled tests. Name the obligation and its required input domain before writing the proof.
- If the toolchain cannot express or discharge that obligation, record the limit and the alternative evidence (such as property-based laws or boundary tests). Leave any unmet closure condition unresolved. Documentation, I/O effects, and platform behavior still need their own relevant checks.

## Check declared interfaces

Distinguish three separate facts: a **declared interface**, a **matching implementation**, and a **discharged proof**.

- Run the `contracts-and-proofs` declaration check from `.agents/factory/profile.md` across the affected packages and their supported targets with warnings denied and the unimplemented-declaration warning explicitly enabled, so manifest suppressions cannot hide a missing implementation.
- Require a matching implementation before completion. A signature check alone does not establish behavior.

## Prove the stated obligation

When the language profile supports a formal prover, run the `contracts-and-proofs` prover command from `.agents/factory/profile.md`:

- Inspect the goal report, not only the process exit status. Require each obligation used as closure evidence to be discharged. Zero proved goals, unknown results, timeouts, and skipped obligations cannot establish that property.
- Check that preconditions admit the required valid inputs; an impossible precondition can make a false postcondition pass. Use valid witnesses and negative controls where practical to check that the contract detects the intended defect.
- Record the checked revision, command, required goals and results, input domain, assumptions, model limits, and toolchain/solver versions and configuration (including any preludes or overrides).
- Review verifier model limits documented in `.agents/factory/profile.md` (such as unbounded arithmetic models, assumed dependency contracts, or axiomatized items). Never add an assumption merely to close a failed goal. Run proofs for affected repository dependency contracts, identify trusted external contracts, and keep runtime boundary, overflow, integration, and target-specific tests.

## Integrate production proofs

- A change that introduces production proof obligations must pin the required proof toolchain in the repository's tool configuration and run those obligations through repository tasks and CI. Check tool availability on the supported platforms before relying on it, and include any new CI job in the repository's merge gate. A local probe with a system-installed solver establishes local capability only.
- Proof checks supplement the `Strict` gate and its conditional tests; they do not replace them. Rerun affected proofs when source, dependencies, specifications, assumptions, toolchain, prover configuration, or the proof model changes.
