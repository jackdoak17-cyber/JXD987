# Fixture publisher release verification

The fixture-core cron, both dedicated cron entries and their recovery core paths, and GitHub's fixture delivery failover must use the reviewed pre-match publisher. A valid self-contained manifest can still describe an older publisher.

Before and after a VPS cutover, export the actual root crontab into restricted scratch. Run the reviewed checkout's `scripts/verify_fixture_publisher_runtimes.py --cron <restricted-crontab-copy> --approved-publisher <publisher-from-exact-reviewed-checkout>` on the host. The approved file comes from the reviewed release, independently of the target directories. The verifier checks all three live scheduler entries, the common core fallback target, exact publisher bytes, and the manifest entry in each reached runtime. Keep the existing full manifest and workload checks. Keep the pinned existing runtime on rollback.

The hosted failover checks the admitted algorithm and the manifest from its own reviewed checkout before starting provider work. The managed database admits only the recorded strict algorithm identifier when a new release becomes readable. An intentional algorithm-version change needs a reviewed database contract and an exact candidate replay before changing any live runtime reference. An existing serving release continues to resolve while a new incompatible build is rejected.

After switching, read the ordinary dedicated and fixture-core publication receipts. Check the managed release identifier, cutoff results and a genuine authenticated serving result. Record the outcome in Operations #226.
