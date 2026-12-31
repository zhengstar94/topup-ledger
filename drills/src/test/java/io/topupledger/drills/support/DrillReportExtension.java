package io.topupledger.drills.support;

import java.util.Optional;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.TestWatcher;

/** Writes the drill result after the test and its @AfterEach global audit have both finished. */
public class DrillReportExtension implements TestWatcher {

    @Override
    public void testSuccessful(ExtensionContext context) {
        finish(context, true, null);
    }

    @Override
    public void testFailed(ExtensionContext context, Throwable cause) {
        finish(context, false, cause);
    }

    @Override
    public void testAborted(ExtensionContext context, Throwable cause) {
        finish(context, false, cause);
    }

    @Override
    public void testDisabled(ExtensionContext context, Optional<String> reason) {
        // A disabled drill has no result; nothing is reported as passed.
    }

    private void finish(ExtensionContext context, boolean passed, Throwable cause) {
        Object instance = context.getRequiredTestInstance();
        if (instance instanceof DrillBase base && base.currentReport() != null) {
            base.currentReport().finish(passed, cause);
        }
    }
}
