#!/usr/bin/env bash
# Undo import-apple-signing.sh: delete the temporary keychain and the notarization key.
set -uo pipefail
if [[ -n ${SIGN_KEYCHAIN:-} && -e $SIGN_KEYCHAIN ]]; then
  security delete-keychain "$SIGN_KEYCHAIN" || true
fi
rm -rf -- "${RUNNER_TEMP:?}/apple-signing"
