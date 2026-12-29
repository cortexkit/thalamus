# Billing reports that name their sign-in

Six billing reports of the Claude sign-in plugin, captured where it hands them to the
runner. All ids, accounts and counts are synthetic. The plugin takes both facts from the
vault's record of the login it used, and leaves out what it doesn't know:

- `vault-original`: provider and method.
- `vault-replacement`: only the method. The login that replaced the first one names no
  matching provider.
- `vault-keep-warm`: only the provider, on a cache-warming request.
- `vault-unknown`, `local-oauth` and `api-key`: no `sign_in`.
