# Plain-text Pi row expectations

The 30 files under `pi/` with a `.json` extension are the original Pi samples. `SHA256SUMS` retains their upstream checksums; the OpenCode samples are not copied. The five `additional/` cases are local renderer inputs based on the old Pi plugin's renderer tests. They don't imply that the service sends display data for those tools.

The `.txt` files were drawn at width 200 from the old AFT Pi renderer functions with a plain theme, using the sample arguments, display `details` and the sample reply's `output`, `text` or error `message` as its text block. Both collapsed and expanded results are recorded. `[Pi call]` and `[Pi result]` mean AFT did not supply that hook; tests verify those hooks are still absent. The upstream `glob` and `apply_patch` cases have no personal tool registration.
