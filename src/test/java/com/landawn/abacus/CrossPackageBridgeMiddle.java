package com.landawn.abacus;

import com.landawn.abacus.eventbus.EventBusDiscoveryRegressionTest;
import com.landawn.abacus.eventbus.Subscriber;

/**
 * Helper in a different package from {@code com.landawn.abacus.eventbus} to verify JLS 8.4.8.1
 * non-inheritance of package-private methods across {@code pkg1 -> pkg2 -> pkg1}.
 */
public class CrossPackageBridgeMiddle extends EventBusDiscoveryRegressionTest.PackagePrivateObjectBase implements Subscriber<String> {
    @Override
    public void on(final String event) {
    }
}
