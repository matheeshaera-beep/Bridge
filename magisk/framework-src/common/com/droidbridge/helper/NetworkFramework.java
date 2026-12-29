package com.droidbridge.helper;

import android.net.LinkProperties;
import android.os.IBinder;
import android.os.ServiceManager;
import java.lang.reflect.Method;
import java.net.InetAddress;
import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;

/** The default network's DNS servers, read from the connectivity service instead of the App. */
final class NetworkFramework {
    private static IBinder cachedConnectivityBinder;
    private static Object cachedConnectivityManager;
    private static Method cachedAsInterface;
    private static Method cachedGetActiveLinkProperties;

    private NetworkFramework() {}

    private static synchronized Object connectivityManager(boolean refresh)
        throws HelperException, ReflectiveOperationException {
        if (!refresh && cachedConnectivityManager != null && cachedConnectivityBinder != null
            && cachedConnectivityBinder.pingBinder()) {
            return cachedConnectivityManager;
        }
        IBinder binder = ServiceManager.getService("connectivity");
        if (binder == null) {
            cachedConnectivityBinder = null;
            cachedConnectivityManager = null;
            throw new HelperException("CAPABILITY_UNAVAILABLE");
        }
        if (cachedAsInterface == null) {
            cachedAsInterface = Class.forName("android.net.IConnectivityManager$Stub")
                .getMethod("asInterface", IBinder.class);
        }
        Object manager = cachedAsInterface.invoke(null, binder);
        if (manager == null) {
            throw new HelperException("CAPABILITY_UNAVAILABLE");
        }
        if (cachedGetActiveLinkProperties == null) {
            cachedGetActiveLinkProperties = manager.getClass().getMethod("getActiveLinkProperties");
        }
        cachedConnectivityBinder = binder;
        cachedConnectivityManager = manager;
        return manager;
    }

    /** `{"dns":[{"server":...}]}` for the active network; an empty list while none is active. */
    static JSONObject dnsServers() throws HelperException, JSONException {
        Object properties;
        try {
            try {
                Object manager = connectivityManager(false);
                properties = cachedGetActiveLinkProperties.invoke(manager);
            } catch (ReflectiveOperationException first) {
                Object manager = connectivityManager(true);
                properties = cachedGetActiveLinkProperties.invoke(manager);
            }
        } catch (ReflectiveOperationException | LinkageError error) {
            throw new HelperException("CAPABILITY_UNAVAILABLE");
        }
        JSONArray servers = new JSONArray();
        if (properties instanceof LinkProperties) {
            for (InetAddress server : ((LinkProperties) properties).getDnsServers()) {
                servers.put(new JSONObject().put("server", server.getHostAddress()));
            }
        }
        return new JSONObject().put("dns", servers);
    }
}
