# Contributing to d-engine

Thank you for your interest in d-engine! We welcome contributions that align with our vision.

## Philosophy: Small, Sharp, Focused

d-engine is a **coordination engine, not a kitchen sink**. We follow these principles:

- **Simple over complex** - single-threaded event loop beats multi-threaded chaos
- **20/80 rule** - solve 80% of real-world problems with 20% of features
- **User-driven, not experiment-driven** - features come from production pain, not wishful thinking
- **Small and beautiful, not large and complete** - like a screw that does one thing perfectly

If your contribution adds complexity without solving a real problem for most users, it will be declined.

---

## Before You Contribute

### For Feature Ideas: Open an Issue First

**All feature PRs require prior discussion in an issue.**

We're building for real production use cases, not theoretical scenarios. When proposing features:

1. **Describe the real-world problem** - "Our company needs X because..." not "It would be cool if..."
2. **Show it's a common need** - Does this solve problems for 80% of users or just your edge case?
3. **Explain why existing features don't work** - What have you tried? Why isn't it sufficient?

Features that don't meet this bar will be deferred or declined, even if the code is good.

### For Bug Fixes: PRs Welcome Directly

Bug fixes with reproduction tests can be submitted directly - no prior issue needed.

---

## Current Focus (Pre-v1.0)

We're in **active development** based on real user feedback. Our priorities evolve as we learn from production deployments.

**Core stability always comes first:**

- Raft protocol correctness under all failure scenarios
- Runtime stability and performance
- Production-grade observability

**We're open to (but not actively working on):**

- Storage backend extensions for cloud-native deployments
- Integration patterns for container orchestration platforms
- Performance optimizations backed by real benchmarks

**Out of scope for v1.0:**

- Alternative consensus protocols (Raft is our foundation)
- Features that violate our simplicity principle
- "Nice to have" additions without clear production use cases

**Roadmap is flexible** - it adapts to real user needs, not preset milestones.

---

## Versioning Policy

Starting after v0.2.4:

- **Patch (0.2.x → 0.2.x+1)**: bug fixes, docs, performance, internal-only changes — no breaking changes
- **Minor (0.2.x → 0.3.0)**: breaking API/behavior changes allowed
- **Pre-release (0.3.0-alpha.N)**: experimental, may break between alphas
- **1.0.0+**: stable API, breaking changes require a major bump

Already-published versions are not reinterpreted retroactively — if a past
tag doesn't match this policy, a new version is cut instead of rewriting history.

---

## Development Workflow

### Quick Setup

```bash
git clone https://github.com/deventlab/d-engine.git
cd d-engine
make test  # Run all tests with nextest (fast, parallel)
```

### Branches

Fork the repository and use any branch name. Open all PRs against `main`.

### Keeping Your PR Up-to-Date

You do not need to rebase when `main` moves forward. Push your changes as new commits. The maintainer updates the branch if needed, and only asks you for help with large conflicts.

### Code Quality

- **Format & Lint**: `make check` (required)
- **Test**: `make test` must pass

---

## Pull Request Guidelines

### PR Title

Write the title like this. The scope is optional, starts with a lowercase letter, and uses only lowercase letters, digits and hyphens:

```
<type>(<scope>): <what changed>
fix(storage): Keep the last entry after a restart
```

Types: `feat`, `fix`, `docs`, `perf`, `refactor`, `style`, `test`, `chore`, `ci`, `revert`.

Your commits can have any message. We squash them when we merge, and the title becomes the commit message on `main`. If the title is wrong, CI tells you how to fix it, or the maintainer changes it for you.

Maintainers work on branches in this repository. There, the title and every commit need a ticket number: `fix(storage) #123: ...`.

### Before Submitting

- [ ] Feature approved in issue (if applicable)
- [ ] `make test` passes locally
- [ ] Added tests for new code
- [ ] Updated docs if API changed

### What We Look For

**Good PRs:**

- Fix bugs with reproduction tests
- Improve documentation clarity
- Add test coverage
- Performance improvements with benchmark proof

**Common Issues:**

- No prior discussion for features
- Solves only your specific edge case
- Adds complexity without clear benefit
- Missing tests or breaks existing ones

### PR Size

- **Preferred**: < 300 lines
- **Large PRs** (> 500 lines) will be asked to split
- Smaller PRs get faster reviews

---

## Review Process

This is a **single-maintainer project** with limited bandwidth:

- CI on your first PR starts after the maintainer approves it
- Small PRs (< 100 lines): ~1-2 weeks
- Large PRs: ~2-4 weeks
- Active development takes priority

**Important**: Even well-written code may be declined if it conflicts with project direction. This keeps d-engine focused and maintainable.

---

## How to Get Priorities Right

**Best ways to contribute:**

1. **Report bugs with clear reproduction steps**
2. **Share your production use case** - "We're using d-engine for X and hit Y problem"
3. **Improve documentation** - where did you get confused?
4. **Add test coverage** - especially for edge cases

**Less effective:**

- "This would be cool" features
- Premature optimizations
- Copying features from other systems without justification

---

## Questions?

- **Bug reports**: Use [Bug Report template](.github/ISSUE_TEMPLATE/bug_report.md)
- **Feature ideas**: Use [Feature Request template](.github/ISSUE_TEMPLATE/feature_request.md)
- **General questions**: Open a [Discussion](https://github.com/deventlab/d-engine/discussions)

---

## License

By contributing, you agree to license your work under:

- [MIT License](LICENSE-MIT) or [Apache License 2.0](LICENSE-APACHE)

---

**Remember**: We value **focus over features**. d-engine is a screw, not a Swiss Army knife.
