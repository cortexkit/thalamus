import { ClaimError } from "./claim.js";
let load;
/** Only the full entry names the helper, so that a bundler finds it from there alone. */
export function provideNative(loader) { load = loader; }
export function native() {
    if (!load)
        throw new ClaimError("registration_helper_unavailable");
    return load();
}
//# sourceMappingURL=registration-loader.js.map