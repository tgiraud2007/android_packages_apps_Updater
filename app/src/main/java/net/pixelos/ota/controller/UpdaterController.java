/*
 * SPDX-FileCopyrightText: The LineageOS Project
 * SPDX-License-Identifier: Apache-2.0
 */
package net.pixelos.ota.controller;

import android.annotation.SuppressLint;
import android.content.Context;
import android.content.Intent;
import android.content.SharedPreferences;
import android.os.PowerManager;
import android.os.SystemClock;
import android.util.Log;

import androidx.preference.PreferenceManager;

import net.pixelos.ota.UpdaterApplication;
import net.pixelos.ota.data.Update;
import net.pixelos.ota.data.UpdateStatus;
import net.pixelos.ota.data.UserPreferencesRepository;
import net.pixelos.ota.data.source.local.UpdatesLocalDataSource;
import net.pixelos.ota.data.source.local.UpdatesDatabase;
import net.pixelos.ota.deviceinfo.DeviceInfoUtils;
import net.pixelos.ota.download.DownloadClient;
import net.pixelos.ota.misc.Constants;
import net.pixelos.ota.misc.Utils;
import net.pixelos.ota.util.InstallUtils;
import net.pixelos.ota.util.NetworkMonitor.NetworkState;

import java.io.File;
import java.io.IOException;
import java.net.HttpURLConnection;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import org.json.JSONException;
import org.json.JSONObject;

public class UpdaterController {

    public static final String ACTION_DOWNLOAD_PROGRESS = "action_download_progress";
    public static final String ACTION_INSTALL_PROGRESS = "action_install_progress";
    public static final String ACTION_UPDATE_REMOVED = "action_update_removed";
    public static final String ACTION_UPDATE_STATUS = "action_update_status_change";
    public static final String EXTRA_DOWNLOAD_ID = "extra_download_id";

    private final String TAG = "UpdaterController";

    private static UpdaterController sUpdaterController;

    private static final int MAX_REPORT_INTERVAL_MS = 1000;
    private static final long INSTALL_START_WAKE_LOCK_TIMEOUT_MS = 10_000;

    private final Context mContext;
    private final UpdatesLocalDataSource mUpdatesLocalDataSource;

    private final PowerManager.WakeLock mWakeLock;

    private final File mDownloadRoot;

    private static final String PREF_FAILED_INCREMENTAL_IDS = "failed_incremental_ids";

    private int mActiveDownloads = 0;
    private final Set<String> mVerifyingUpdates = ConcurrentHashMap.newKeySet();
    private final Set<String> mStreamingFallbackIds = ConcurrentHashMap.newKeySet();
    private final ExecutorService mIoExecutor = Executors.newSingleThreadExecutor();
    private final ExecutorService mVerifyExecutor = Executors.newSingleThreadExecutor();
    private final CountDownLatch mInitializedLatch = new CountDownLatch(1);

    public static synchronized UpdaterController getInstance(Context context) {
        if (sUpdaterController == null) {
            UserPreferencesRepository userPreferencesRepository =
                    ((UpdaterApplication) context.getApplicationContext())
                            .getUserPreferencesRepository();
            sUpdaterController = new UpdaterController(context, userPreferencesRepository);
        }
        return sUpdaterController;
    }

    private UpdaterController(Context context, UserPreferencesRepository userPreferencesRepository) {
        mUpdatesLocalDataSource =
                new UpdatesLocalDataSource(UpdatesDatabase.getInstance(context).updateDao());
        mDownloadRoot = Utils.getDownloadPath(context);
        PowerManager powerManager = context.getSystemService(PowerManager.class);
        mWakeLock = powerManager.newWakeLock(PowerManager.PARTIAL_WAKE_LOCK, "Updater:wakelock");
        mWakeLock.setReferenceCounted(false);
        mContext = context.getApplicationContext();

        mIoExecutor.execute(() -> {
            try {
                Utils.cleanupDownloadsDir(context, userPreferencesRepository);
                for (Update update : mUpdatesLocalDataSource.getUpdates()) {
                    addUpdate(update, update.isAvailableOnline());
                }
            } finally {
                mInitializedLatch.countDown();
            }
        });
    }

    void awaitInitialized() {
        try {
            mInitializedLatch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static class DownloadEntry {
        Update mUpdate;
        DownloadClient mDownloadClient;
        private DownloadEntry(Update update) {
            mUpdate = update;
        }
    }

    private final Map<String, DownloadEntry> mDownloads = new ConcurrentHashMap<>();

    void notifyUpdateChange(String downloadId) {
        Intent intent = new Intent();
        intent.setAction(ACTION_UPDATE_STATUS);
        intent.setPackage(mContext.getPackageName());
        intent.putExtra(EXTRA_DOWNLOAD_ID, downloadId);
        mContext.sendBroadcast(intent);
    }

    void notifyUpdateDelete(String downloadId) {
        Intent intent = new Intent();
        intent.setAction(ACTION_UPDATE_REMOVED);
        intent.setPackage(mContext.getPackageName());
        intent.putExtra(EXTRA_DOWNLOAD_ID, downloadId);
        mContext.sendBroadcast(intent);
    }

    void notifyDownloadProgress(String downloadId) {
        Intent intent = new Intent();
        intent.setAction(ACTION_DOWNLOAD_PROGRESS);
        intent.setPackage(mContext.getPackageName());
        intent.putExtra(EXTRA_DOWNLOAD_ID, downloadId);
        mContext.sendBroadcast(intent);
    }

    void notifyInstallProgress(String downloadId) {
        Intent intent = new Intent();
        intent.setAction(ACTION_INSTALL_PROGRESS);
        intent.setPackage(mContext.getPackageName());
        intent.putExtra(EXTRA_DOWNLOAD_ID, downloadId);
        mContext.sendBroadcast(intent);
    }

    private void tryReleaseWakelock() {
        if (!hasActiveDownloads() && !isVerifyingUpdate()) {
            mWakeLock.release();
        }
    }

    private void addDownloadClient(DownloadEntry entry, DownloadClient downloadClient) {
        if (entry.mDownloadClient != null) {
            return;
        }
        entry.mDownloadClient = downloadClient;
        mActiveDownloads++;
    }

    private void removeDownloadClient(DownloadEntry entry) {
        if (entry.mDownloadClient == null) {
            return;
        }
        entry.mDownloadClient = null;
        mActiveDownloads--;
    }

    private DownloadClient.DownloadCallback getDownloadCallback(final String downloadId) {
        return new DownloadClient.DownloadCallback() {

            @Override
            public void onResponse(DownloadClient.Headers headers) {
                final DownloadEntry entry = mDownloads.get(downloadId);
                if (entry == null) {
                    return;
                }
                final Update newUpdate;
                synchronized (entry) {
                    final Update update = entry.mUpdate;
                    Update.Builder builder = update.toBuilder();
                    String contentLength = headers.get("Content-Length");
                    if (contentLength != null) {
                        try {
                            long size = Long.parseLong(contentLength);
                            if (update.getFileSize() < size) {
                                builder.setFileSize(size);
                            }
                        } catch (NumberFormatException e) {
                            Log.e(TAG, "Could not get content-length");
                        }
                    }
                    builder.setStatus(UpdateStatus.DOWNLOADING);
                    newUpdate = builder.build();
                    entry.mUpdate = newUpdate;
                }
                mIoExecutor.execute(() -> mUpdatesLocalDataSource.addUpdate(newUpdate));
                notifyUpdateChange(downloadId);
            }

            @Override
            public void onSuccess() {
                Log.d(TAG, "Download complete");
                DownloadEntry entry = mDownloads.get(downloadId);
                if (entry != null) {
                    synchronized (entry) {
                        entry.mUpdate = entry.mUpdate.withStatus(UpdateStatus.VERIFYING);
                    }
                    removeDownloadClient(entry);
                    verifyUpdateAsync(downloadId);
                    notifyUpdateChange(downloadId);
                }
            }

            @Override
            public void onFailure(boolean cancelled) {
                if (cancelled) {
                    Log.d(TAG, "Download cancelled");
                    // Already notified
                } else {
                    DownloadEntry entry = mDownloads.get(downloadId);
                    if (entry != null) {
                        Log.e(TAG, "Download failed");
                        removeDownloadClient(entry);
                        synchronized (entry) {
                            entry.mUpdate = entry.mUpdate.withStatus(UpdateStatus.PAUSED_ERROR);
                        }
                        notifyUpdateChange(downloadId);
                    }
                }
                tryReleaseWakelock();
            }

            @Override
            public void onFailure(boolean cancelled, int responseCode) {
                DownloadEntry entry = mDownloads.get(downloadId);
                if (cancelled || responseCode != HttpURLConnection.HTTP_NOT_FOUND || entry == null
                        || !markIncrementalFailed(downloadId, UpdateStatus.DELETED)) {
                    onFailure(cancelled);
                    return;
                }
                Log.e(TAG, "Incremental is gone from the server");
                removeDownloadClient(entry);
                notifyUpdateChange(downloadId);
                tryReleaseWakelock();
            }
        };
    }

    private DownloadClient.ProgressListener getProgressListener(final String downloadId) {
        return new DownloadClient.ProgressListener() {
            private long mLastUpdate = 0;
            private int mProgress = 0;

            @Override
            public void update(long bytesRead, long contentLength, long speed, long eta) {
                DownloadEntry entry = mDownloads.get(downloadId);
                if (entry == null) {
                    return;
                }
                Update update = entry.mUpdate;
                if (contentLength <= 0) {
                    if (update.getFileSize() <= 0) {
                        return;
                    } else {
                        contentLength = update.getFileSize();
                    }
                }
                if (contentLength <= 0) {
                    return;
                }
                final long now = SystemClock.elapsedRealtime();
                int progress = Math.round(bytesRead * 100f / contentLength);
                if (progress != mProgress || now - mLastUpdate > MAX_REPORT_INTERVAL_MS) {
                    mProgress = progress;
                    mLastUpdate = now;
                    synchronized (entry) {
                        entry.mUpdate = entry.mUpdate.toBuilder()
                                .setProgress(progress)
                                .setEta(eta)
                                .setSpeed(speed)
                                .build();
                    }
                    notifyDownloadProgress(downloadId);
                }
            }
        };
    }

    private boolean shouldAutoInstall(Update update) {
        return DeviceInfoUtils.isABDevice()
                && !Update.LOCAL_ID.equals(update.getDownloadId())
                && InstallUtils.canInstall(update)
                && !isInstallingUpdate()
                && !InstallUtils.isScratchMounted()
                && ((UpdaterApplication) mContext).getBatteryMonitor()
                        .getCurrentBatteryState().isLevelOk();
    }

    @SuppressLint({"SetWorldReadable", "WakelockTimeout"})
    private void verifyUpdateAsync(final String downloadId) {
        mVerifyingUpdates.add(downloadId);
        mWakeLock.acquire();
        mVerifyExecutor.execute(() -> {
            DownloadEntry entry = mDownloads.get(downloadId);
            if (entry == null) {
                mVerifyingUpdates.remove(downloadId);
                tryReleaseWakelock();
                return;
            }
            File file = entry.mUpdate.getFile();
            boolean autoInstall = false;
            if (file.exists() && verifyPackage(file)) {
                file.setReadable(true, false);
                Update verified;
                synchronized (entry) {
                    verified = entry.mUpdate.withStatus(UpdateStatus.VERIFIED);
                    entry.mUpdate = verified;
                }
                mIoExecutor.execute(() ->
                        mUpdatesLocalDataSource.changeStatus(downloadId, UpdateStatus.VERIFIED));
                autoInstall = shouldAutoInstall(verified);
            } else if (!markIncrementalFailed(downloadId, UpdateStatus.VERIFICATION_FAILED)) {
                mIoExecutor.execute(() -> mUpdatesLocalDataSource.removeUpdate(downloadId));
                synchronized (entry) {
                    entry.mUpdate = entry.mUpdate.toBuilder()
                            .setProgress(0)
                            .setStatus(UpdateStatus.VERIFICATION_FAILED)
                            .build();
                }
            }
            mVerifyingUpdates.remove(downloadId);
            if (autoInstall) {
                try {
                    Utils.triggerUpdate(mContext, downloadId);
                    if (!hasActiveDownloads() && !isVerifyingUpdate()) {
                        // Stay awake until ABUpdateInstaller holds its own wake lock.
                        mWakeLock.acquire(INSTALL_START_WAKE_LOCK_TIMEOUT_MS);
                    }
                    return;
                } catch (IllegalStateException e) {
                    Log.e(TAG, "Could not auto-start update install", e);
                }
            }
            notifyUpdateChange(downloadId);
            tryReleaseWakelock();
        });
    }

    private boolean verifyPackage(File file) {
        try {
            android.os.RecoverySystem.verifyPackage(file, null, null);
            Log.e(TAG, "Verification successful");
            return true;
        } catch (Exception e) {
            Log.e(TAG, "Verification failed", e);
            if (file.exists()) {
                //noinspection ResultOfMethodCallIgnored
                file.delete();
            } else {
                // The download was probably stopped. Exit silently
                Log.e(TAG, "Error while verifying the file", e);
            }
            return false;
        }
    }

    public void setUpdatesAvailableOnline(List<String> downloadIds, boolean purgeList) {
        List<String> toRemove = new ArrayList<>();
        for (DownloadEntry entry : mDownloads.values()) {
            boolean online = downloadIds.contains(entry.mUpdate.getDownloadId());
            entry.mUpdate = entry.mUpdate.withAvailableOnline(online);
            if (!online && purgeList &&
                    entry.mUpdate.getStatus().getPersistentStatus() == 0) {
                toRemove.add(entry.mUpdate.getDownloadId());
            }
        }
        for (String downloadId : toRemove) {
            Log.d(TAG, downloadId + " no longer available online, removing");
            mDownloads.remove(downloadId);
            notifyUpdateDelete(downloadId);
        }
    }

    public boolean addUpdate(Update update) {
        return addUpdate(update, true);
    }

    public void addLocalUpdate(Update update) {
        Update localUpdate = update.withAvailableOnline(false);
        mDownloads.put(localUpdate.getDownloadId(), new DownloadEntry(localUpdate));
        mUpdatesLocalDataSource.addUpdate(localUpdate);
    }

    public boolean addUpdate(final Update updateInfo, boolean availableOnline) {
        Log.d(TAG, "Adding download: " + updateInfo.getDownloadId());
        if (mDownloads.containsKey(updateInfo.getDownloadId())) {
            Log.d(TAG, "Download (" + updateInfo.getDownloadId() + ") already added");
            DownloadEntry entry = mDownloads.get(updateInfo.getDownloadId());
            if (entry != null) {
                synchronized (entry) {
                    entry.mUpdate = entry.mUpdate.toBuilder()
                            .setAvailableOnline(availableOnline)
                            .setDownloadUrl(updateInfo.getDownloadUrl())
                            .setOsPatchLevel(updateInfo.getOsPatchLevel())
                            .setOsSdkLevel(updateInfo.getOsSdkLevel())
                            .setPayloadMetadataOffset(updateInfo.getPayloadMetadataOffset())
                            .setPayloadMetadataSize(updateInfo.getPayloadMetadataSize())
                            .setPayloadOffset(updateInfo.getPayloadOffset())
                            .setPayloadSize(updateInfo.getPayloadSize())
                            .setPayloadPropertiesOffset(updateInfo.getPayloadPropertiesOffset())
                            .setPayloadPropertiesSize(updateInfo.getPayloadPropertiesSize())
                            .build();
                }
            }
            return false;
        }
        Update.Builder builder = updateInfo.toBuilder();
        if (updateInfo.getStatus().hasVerifiedPackage()) {
            boolean isLocallyValid = true;
            if (updateInfo.getFile() == null || !updateInfo.getFile().exists()) {
                isLocallyValid = false;
                builder.setStatus(UpdateStatus.UPDATE_AVAILABLE);
                builder.setProgress(0);
            }

            if (!isLocallyValid && !availableOnline) {
                deleteUpdateAsync(updateInfo);
                Log.d(TAG, updateInfo.getDownloadId() + " had an invalid status and is not online");
                return false;
            }
        } else if (updateInfo.getStatus() == UpdateStatus.PAUSED ||
                updateInfo.getStatus() == UpdateStatus.PAUSED_ERROR) {
            boolean isLocallyValid = true;
            if (updateInfo.getFile() == null || !updateInfo.getFile().exists()) {
                isLocallyValid = false;
                builder.setStatus(UpdateStatus.UPDATE_AVAILABLE);
                builder.setProgress(0);
            } else if (updateInfo.getFileSize() > 0) {
                builder.setStatus(UpdateStatus.PAUSED);
                int progress = Math.round(
                        updateInfo.getFile().length() * 100f / updateInfo.getFileSize());
                builder.setProgress(progress);
            }

            if (!isLocallyValid && !availableOnline) {
                deleteUpdateAsync(updateInfo);
                Log.d(TAG, updateInfo.getDownloadId() + " had an invalid status and is not online");
                return false;
            }
        }
        builder.setAvailableOnline(availableOnline);
        mDownloads.put(updateInfo.getDownloadId(), new DownloadEntry(builder.build()));
        return true;
    }

    @SuppressLint("WakelockTimeout")
    public void startDownload(String downloadId) {
        Log.d(TAG, "Starting " + downloadId);
        if (!mDownloads.containsKey(downloadId) || isDownloading(downloadId)) {
            return;
        }
        pauseActiveDownloads();
        DownloadEntry entry = mDownloads.get(downloadId);
        if (entry == null) {
            Log.e(TAG, "Could not get download entry");
            return;
        }
        Update update = entry.mUpdate;
        File destination = new File(mDownloadRoot, update.getName());
        if (destination.exists()) {
            destination = Utils.appendSequentialNumber(destination);
            Log.d(TAG, "Changing name with " + destination.getName());
        }
        entry.mUpdate = update.toBuilder()
                .setFile(destination)
                .setInstallProgress(0)
                .setVerifying(false)
                .setFinalizing(false)
                .build();
        DownloadClient downloadClient;
        try {
            downloadClient = new DownloadClient.Builder()
                    .setHttpClient(((UpdaterApplication) mContext).getHttpClient())
                    .setContext(mContext)
                    .setUrl(entry.mUpdate.getDownloadUrl())
                    .setDestination(entry.mUpdate.getFile())
                    .setDownloadCallback(getDownloadCallback(downloadId))
                    .setProgressListener(getProgressListener(downloadId))
                    .setUseDuplicateLinks(true)
                    .build();
        } catch (IOException exception) {
            Log.e(TAG, "Could not build download client");
            entry.mUpdate = entry.mUpdate.withStatus(UpdateStatus.PAUSED_ERROR);
            notifyUpdateChange(downloadId);
            return;
        }
        addDownloadClient(entry, downloadClient);
        entry.mUpdate = entry.mUpdate.withStatus(UpdateStatus.STARTING);
        notifyUpdateChange(downloadId);
        downloadClient.start();
        mWakeLock.acquire();
    }

    @SuppressLint("WakelockTimeout")
    public void resumeDownload(String downloadId) {
        Log.d(TAG, "Resuming " + downloadId);
        if (!mDownloads.containsKey(downloadId) || isDownloading(downloadId)) {
            return;
        }
        pauseActiveDownloads();
        DownloadEntry entry = mDownloads.get(downloadId);
        if (entry == null) {
            Log.e(TAG, "Could not get download entry");
            return;
        }
        Update update = entry.mUpdate;
        File file = update.getFile();
        if (file == null || !file.exists()) {
            Log.e(TAG, "The destination file of " + downloadId + " doesn't exist, can't resume");
            entry.mUpdate = entry.mUpdate.withStatus(UpdateStatus.PAUSED_ERROR);
            notifyUpdateChange(downloadId);
            return;
        }
        if (isFullyDownloaded(update)) {
            Log.d(TAG, "File already downloaded, starting verification");
            entry.mUpdate = entry.mUpdate.withStatus(UpdateStatus.VERIFYING);
            verifyUpdateAsync(downloadId);
            notifyUpdateChange(downloadId);
        } else {
            DownloadClient downloadClient;
            try {
                downloadClient = new DownloadClient.Builder()
                        .setHttpClient(((UpdaterApplication) mContext).getHttpClient())
                        .setContext(mContext)
                        .setUrl(update.getDownloadUrl())
                        .setDestination(update.getFile())
                        .setDownloadCallback(getDownloadCallback(downloadId))
                        .setProgressListener(getProgressListener(downloadId))
                        .setUseDuplicateLinks(true)
                        .build();
            } catch (IOException exception) {
                Log.e(TAG, "Could not build download client");
                entry.mUpdate = entry.mUpdate.withStatus(UpdateStatus.PAUSED_ERROR);
                notifyUpdateChange(downloadId);
                return;
            }
            addDownloadClient(entry, downloadClient);
            entry.mUpdate = entry.mUpdate.withStatus(UpdateStatus.STARTING);
            notifyUpdateChange(downloadId);
            downloadClient.resume();
            mWakeLock.acquire();
        }
    }

    public void pauseDownload(String downloadId) {
        Log.d(TAG, "Pausing " + downloadId);
        if (!isDownloading(downloadId)) {
            return;
        }

        DownloadEntry entry = mDownloads.get(downloadId);
        if (entry != null) {
            entry.mDownloadClient.cancel();
            removeDownloadClient(entry);
            synchronized (entry) {
                entry.mUpdate = entry.mUpdate.toBuilder()
                        .setStatus(UpdateStatus.PAUSED)
                        .setEta(0)
                        .setSpeed(0)
                        .build();
            }
            notifyUpdateChange(downloadId);
        }
    }

    private void deleteUpdateAsync(final Update update) {
        mIoExecutor.execute(() -> {
            File file = update.getFile();
            if (file != null && file.exists() && !file.delete()) {
                Log.e(TAG, "Could not delete " + file.getAbsolutePath());
            }
            mUpdatesLocalDataSource.removeUpdate(update.getDownloadId());
        });
    }

    public void deleteUpdate(String downloadId) {
        Log.d(TAG, "Deleting update: " + downloadId);
        if (!mDownloads.containsKey(downloadId) || isDownloading(downloadId)) {
            return;
        }
        DownloadEntry entry = mDownloads.get(downloadId);
        if (entry != null) {
            Update update;
            synchronized (entry) {
                update = entry.mUpdate.toBuilder()
                        .setStatus(UpdateStatus.DELETED)
                        .setProgress(0)
                        .build();
                entry.mUpdate = update;
            }
            deleteUpdateAsync(update);

            if (!update.isAvailableOnline()) {
                Log.d(TAG, "Download no longer available online, removing");
                mDownloads.remove(downloadId);
                notifyUpdateDelete(downloadId);
            } else {
                notifyUpdateChange(downloadId);
            }
        }
    }

    public void cancelDownload(String downloadId) {
        Log.d(TAG, "Cancelling download: " + downloadId);
        DownloadEntry entry = mDownloads.get(downloadId);
        if (entry == null) {
            return;
        }
        // Pause the download if it's active
        if (isDownloading(downloadId)) {
            entry.mDownloadClient.cancel();
            removeDownloadClient(entry);
        }
        Update update;
        synchronized (entry) {
            update = entry.mUpdate.toBuilder()
                    .setStatus(UpdateStatus.DELETED)
                    .setProgress(0)
                    .setEta(0)
                    .setSpeed(0)
                    .build();
            entry.mUpdate = update;
        }
        deleteUpdateAsync(update);

        if (!update.isAvailableOnline()) {
            Log.d(TAG, "Download no longer available online, removing");
            mDownloads.remove(downloadId);
            notifyUpdateDelete(downloadId);
        } else {
            notifyUpdateChange(downloadId);
        }
        tryReleaseWakelock();
    }

    public List<Update> getUpdates() {
        List<Update> updates = new ArrayList<>();
        for (DownloadEntry entry : mDownloads.values()) {
            updates.add(entry.mUpdate);
        }
        return updates;
    }

    public Update getUpdate(String downloadId) {
        if (downloadId == null) {
            return null;
        }
        DownloadEntry entry = mDownloads.get(downloadId);
        return entry != null ? entry.mUpdate : null;
    }

    private JSONObject getIncrementalLinks() {
        String raw = PreferenceManager.getDefaultSharedPreferences(mContext)
                .getString(Constants.PREF_INCREMENTAL_LINKS, "{}");
        try {
            return new JSONObject(raw);
        } catch (JSONException e) {
            return new JSONObject();
        }
    }

    public Update getIncrementalForFull(String fullDownloadId) {
        String deltaUrl = getIncrementalLinks().optString(fullDownloadId, null);
        if (deltaUrl == null) {
            return null;
        }
        for (DownloadEntry entry : mDownloads.values()) {
            if (deltaUrl.equals(entry.mUpdate.getDownloadUrl())) {
                return entry.mUpdate;
            }
        }
        return null;
    }

    public Update getFullFallback(String downloadId) {
        DownloadEntry failed = mDownloads.get(downloadId);
        if (failed == null || failed.mUpdate.getDownloadUrl() == null) {
            return null;
        }
        String deltaUrl = failed.mUpdate.getDownloadUrl();
        JSONObject links = getIncrementalLinks();
        Iterator<String> fullIds = links.keys();
        while (fullIds.hasNext()) {
            String fullId = fullIds.next();
            if (deltaUrl.equals(links.optString(fullId, null))) {
                DownloadEntry full = mDownloads.get(fullId);
                if (full != null && full.mUpdate.isAvailableOnline()) {
                    return full.mUpdate;
                }
            }
        }
        return null;
    }

    private boolean isDeltaUsable(Update delta) {
        UpdateStatus status = delta.getStatus();
        return status != UpdateStatus.INSTALLATION_FAILED
                && status != UpdateStatus.VERIFICATION_FAILED
                && status != UpdateStatus.INSTALLATION_CANCELLED
                && status != UpdateStatus.DELETED
                && !PreferenceManager.getDefaultSharedPreferences(mContext)
                        .getStringSet(PREF_FAILED_INCREMENTAL_IDS, Set.of())
                        .contains(delta.getDownloadId());
    }

    public String getDisplayUpdateId() {
        String spentIncrementalFullId = null;
        for (DownloadEntry entry : mDownloads.values()) {
            Update delta = getIncrementalForFull(entry.mUpdate.getDownloadId());
            if (delta == null) {
                continue;
            }
            if (isDeltaUsable(delta)) {
                return delta.getDownloadId();
            }
            spentIncrementalFullId = entry.mUpdate.getDownloadId();
        }
        return spentIncrementalFullId;
    }

    void markInstallationFailed(String downloadId) {
        if (!markIncrementalFailed(downloadId, UpdateStatus.INSTALLATION_FAILED)) {
            Update update = getUpdate(downloadId);
            if (update == null) {
                return;
            }
            setUpdate(downloadId, update.toBuilder()
                    .setInstallProgress(0)
                    .setStatus(UpdateStatus.INSTALLATION_FAILED)
                    .build());
        }
        notifyUpdateChange(downloadId);
    }

    void markNotEnoughSpace(String downloadId) {
        Update update = getUpdate(downloadId);
        if (update == null) {
            return;
        }
        setUpdate(downloadId, update.toBuilder()
                .setInstallProgress(0)
                .setStatus(UpdateStatus.NOT_ENOUGH_SPACE)
                .build());
        notifyUpdateChange(downloadId);
    }

    /** Marks a failed incremental so its full package is shown. Returns false for other updates. */
    boolean markIncrementalFailed(String downloadId, UpdateStatus status) {
        if (getFullFallback(downloadId) == null) {
            return false;
        }
        Update failed = getUpdate(downloadId).toBuilder()
                .setProgress(0)
                .setInstallProgress(0)
                .setStatus(status)
                .build();
        setUpdate(downloadId, failed);

        SharedPreferences preferences = PreferenceManager.getDefaultSharedPreferences(mContext);
        Set<String> failedIds = new HashSet<>(
                preferences.getStringSet(PREF_FAILED_INCREMENTAL_IDS, Set.of()));
        failedIds.add(downloadId);
        preferences.edit().putStringSet(PREF_FAILED_INCREMENTAL_IDS, failedIds).apply();
        mIoExecutor.execute(() -> {
            File file = failed.getFile();
            if (file != null) {
                //noinspection ResultOfMethodCallIgnored
                file.delete();
            }
            mUpdatesLocalDataSource.changeStatus(downloadId, UpdateStatus.DELETED);
        });
        return true;
    }

    public void setUpdate(String downloadId, Update update) {
        DownloadEntry entry = mDownloads.get(downloadId);
        if (entry != null) {
            synchronized (entry) {
                entry.mUpdate = update;
            }
        }
    }

    public boolean canStreamUpdate(Update update, boolean streamUpdatesEnabled) {
        return !mStreamingFallbackIds.contains(update.getDownloadId())
                && InstallUtils.canStreamUpdate(update, streamUpdatesEnabled);
    }

    synchronized boolean fallbackToFullDownload(String downloadId) {
        if (isDownloading(downloadId) || isInstallingUpdate()) {
            return false;
        }
        Update update = getUpdate(downloadId);
        if (update == null || !update.isAvailableOnline() || update.getDownloadUrl() == null
                || update.hasFullyDownloadedPackage() || getFullFallback(downloadId) != null) {
            return false;
        }
        UpdaterApplication application = (UpdaterApplication) mContext;
        NetworkState networkState = application.getNetworkMonitor().getCurrentNetworkState();
        if (!networkState.isOnline()) {
            return false;
        }
        mStreamingFallbackIds.add(downloadId);
        if (networkState.isMetered() && application.getUserPreferencesRepository()
                .getMeteredNetworkWarningBlocking()) {
            // Leave the download to the user, whose tap shows the metered network warning.
            return false;
        }
        Log.w(TAG, "Streaming unavailable for " + downloadId + ", falling back to full download");
        startDownload(downloadId);
        return true;
    }

    public boolean isDownloading(String downloadId) {
        //noinspection ConstantConditions
        return mDownloads.containsKey(downloadId) &&
                mDownloads.get(downloadId).mDownloadClient != null;
    }

    public boolean hasActiveDownloads() {
        return mActiveDownloads > 0;
    }

    public boolean isVerifyingUpdate() {
        return !mVerifyingUpdates.isEmpty();
    }

    public boolean isVerifyingUpdate(String downloadId) {
        return mVerifyingUpdates.contains(downloadId);
    }

    public boolean isInstallingUpdate() {
        return UpdateInstaller.isInstalling() ||
                ABUpdateInstaller.isInstallingUpdate(mContext);
    }

    public boolean isInstallingUpdate(String downloadId) {
        return UpdateInstaller.isInstalling(downloadId) ||
                ABUpdateInstaller.isInstallingUpdate(mContext, downloadId);
    }

    public boolean isBusy() {
        return hasActiveDownloads() || isVerifyingUpdate() || isInstallingUpdate();
    }

    public boolean isInstallingABUpdate() {
        return ABUpdateInstaller.isInstallingUpdate(mContext);
    }

    public boolean isWaitingForReboot(String downloadId) {
        return ABUpdateInstaller.isWaitingForReboot(mContext, downloadId);
    }

    private void pauseActiveDownloads() {
        for (DownloadEntry entry : mDownloads.values()) {
            if (isDownloading(entry.mUpdate.getDownloadId())) {
                pauseDownload(entry.mUpdate.getDownloadId());
            }
        }
    }
    public boolean isFullyDownloaded(Update update) {
        return update.hasFullyDownloadedPackage();
    }
}
