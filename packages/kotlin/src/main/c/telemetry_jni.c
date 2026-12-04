#include <jni.h>
#include "telemetry.h"

static void report_status(JNIEnv *env, int32_t status) {
    const char *message;
    switch (status) {
        case 1: message = "Invalid telemetry input"; break;
        case 2: message = "Invalid telemetry handle"; break;
        default: message = "Telemetry SDK call failed"; break;
    }
    jclass exception = (*env)->FindClass(env, "java/lang/IllegalStateException");
    if (exception != NULL) {
        (*env)->ThrowNew(env, exception, message);
    }
}

JNIEXPORT jlong JNICALL Java_com_schwarzinfo_telemetry_NativeTelemetry_init(
    JNIEnv *env, jobject unused, jbyteArray config
) {
    (void)unused;
    if (config == NULL) {
        report_status(env, 1);
        return 0;
    }
    jsize length = (*env)->GetArrayLength(env, config);
    if (length <= 0 || length > 1024 * 1024) {
        report_status(env, 1);
        return 0;
    }
    jbyte *data = (*env)->GetByteArrayElements(env, config, NULL);
    if (data == NULL) {
        return 0;
    }
    uint64_t handle = 0;
    int32_t status = telemetry_v1_init((const uint8_t *)data, (size_t)length, &handle);
    (*env)->ReleaseByteArrayElements(env, config, data, JNI_ABORT);
    if (status != 0) {
        report_status(env, status);
    }
    return (jlong)handle;
}

JNIEXPORT jbyteArray JNICALL Java_com_schwarzinfo_telemetry_NativeTelemetry_command(
    JNIEnv *env, jobject unused, jlong handle, jbyteArray command
) {
    (void)unused;
    if (command == NULL) {
        report_status(env, 1);
        return NULL;
    }
    jsize length = (*env)->GetArrayLength(env, command);
    if (length <= 0 || length > 1024 * 1024) {
        report_status(env, 1);
        return NULL;
    }
    jbyte *data = (*env)->GetByteArrayElements(env, command, NULL);
    if (data == NULL) {
        return NULL;
    }
    TelemetryBuffer result = {0};
    int32_t status = telemetry_v1_command(
        (uint64_t)handle, (const uint8_t *)data, (size_t)length, &result
    );
    (*env)->ReleaseByteArrayElements(env, command, data, JNI_ABORT);

    jbyteArray reply = NULL;
    if (status == 0 && result.len <= INT32_MAX) {
        reply = (*env)->NewByteArray(env, (jsize)result.len);
        if (reply != NULL && result.len != 0) {
            (*env)->SetByteArrayRegion(env, reply, 0, (jsize)result.len, (const jbyte *)result.data);
        }
    }
    if (result.data != NULL) {
        telemetry_v1_buffer_free(result);
    }
    if (status != 0 || (reply == NULL && !(*env)->ExceptionCheck(env))) {
        report_status(env, status);
    }
    return reply;
}

JNIEXPORT void JNICALL Java_com_schwarzinfo_telemetry_NativeTelemetry_destroy(
    JNIEnv *env, jobject unused, jlong handle
) {
    (void)unused;
    int32_t status = telemetry_v1_destroy((uint64_t)handle);
    if (status != 0) {
        report_status(env, status);
    }
}
