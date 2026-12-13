/* SPDX-License-Identifier: Apache-2.0 */
package io.github.paf91.nifi.opcua;

import org.eclipse.milo.opcua.sdk.server.ManagedNamespaceWithLifecycle;
import org.eclipse.milo.opcua.sdk.server.OpcUaServer;
import org.eclipse.milo.opcua.sdk.server.items.DataItem;
import org.eclipse.milo.opcua.sdk.server.items.MonitoredItem;
import org.eclipse.milo.opcua.sdk.server.nodes.UaVariableNode;
import org.eclipse.milo.opcua.sdk.server.util.SubscriptionModel;

import java.util.List;

final class LiveEngineeringUnitsNamespace extends ManagedNamespaceWithLifecycle {
    private final SubscriptionModel model;

    LiveEngineeringUnitsNamespace(OpcUaServer server) {
        super(server, "urn:nifi:live-units-test");
        model = new SubscriptionModel(server, this);
        getLifecycleManager().addLifecycle(model);
    }

    UaVariableNode addAnalogItem(String name, double initial) {
        return LiveEngineeringUnitsTest.createAnalogItem(
                getNodeContext(), getNamespaceIndex(), name, initial);
    }

    @Override
    public void onDataItemsCreated(List<DataItem> items) {
        model.onDataItemsCreated(items);
    }

    @Override
    public void onDataItemsModified(List<DataItem> items) {
        model.onDataItemsModified(items);
    }

    @Override
    public void onDataItemsDeleted(List<DataItem> items) {
        model.onDataItemsDeleted(items);
    }

    @Override
    public void onMonitoringModeChanged(List<MonitoredItem> items) {
        model.onMonitoringModeChanged(items);
    }
}
