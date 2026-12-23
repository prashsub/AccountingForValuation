# Execution boundaries

The supported workflow is manual. Install from source, run the offline examples and tests, and inspect the output locally. No scheduled job, managed service, hosted database, deployment or CI workflow is required.

The public tests use synthetic fixtures. Only a deliberate online refresh or the optional acquisition tool needs a real SEC contact. Keep any environment variable in the calling shell. Avoid printing it or copying it into issue reports, shared logs or examples.

Use a separate private output directory for each experiment. A Git ignore pattern does not encrypt files or govern cloud sync. Keep credentials, provider payloads, financial histories, manual judgments and reports out of build artifacts and public repositories. A future CI proposal should operate on synthetic inputs with no credentials. An external data job would need separate access, data-retention, cost and scheduling review.
