import { installVault } from "./head/vault.ts";

// Sign-in packages need the scoped vault relay, but an inventory-only Pi never attaches.
export default function catalog() {
  installVault(process.env);
}
