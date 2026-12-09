Attaching a request to a bundle is now safe to repeat: a request already on the bundle, or arriving after `finalize_bundle`, is left off instead of adding a second row and count (#1356).
