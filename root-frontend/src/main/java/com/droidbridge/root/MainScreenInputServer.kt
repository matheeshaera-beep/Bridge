package com.droidbridge.root

import android.system.ErrnoException
import android.system.Os
import android.system.OsConstants
import android.system.StructPollfd
import com.droidbridge.secondscreen.MainScreenInput
import java.io.BufferedInputStream
import java.io.DataInputStream
import java.io.DataOutputStream
import java.io.EOFException
import java.io.FileDescriptor
import java.io.FileInputStream
import java.io.FileOutputStream
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import kotlin.system.exitProcess
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonObject

/**
 * The root edition's input for the main screen, a process of the daemon's own with the framing of
 * [SecondScreenServer]. The end of its requests cancels the input in progress: the daemon closes
 * them to stop it, and they also end when the daemon dies. Exits after [IDLE_MS] without requests
 * so no idle JVM stays resident.
 */
internal object MainScreenInputServer {
    @JvmStatic
    fun main(arguments: Array<String>) {
        require(arguments.isEmpty())
        val rawIn = BufferedInputStream(FileInputStream(FileDescriptor.`in`), 8192)
        val requests = DataInputStream(rawIn)
        val answers = DataOutputStream(FileOutputStream(FileDescriptor.out).buffered())
        val worker = Executors.newSingleThreadExecutor()
        var latest: MainScreenInput? = null
        val pollFd = arrayOf(
            StructPollfd().apply {
                fd = FileDescriptor.`in`
                events = OsConstants.POLLIN.toShort()
            },
        )
        while (true) {
            if (rawIn.available() == 0) {
                val ready = try {
                    Os.poll(pollFd, IDLE_MS)
                } catch (err: ErrnoException) {
                    if (err.errno == OsConstants.EINTR) continue else break
                }
                if (ready == 0) break
            }
            val size = try {
                requests.readInt()
            } catch (_: EOFException) {
                break
            }
            require(size in 1..MAX_REQUEST_BYTES) { "invalid input request length" }
            val request = Json.parseToJsonElement(ByteArray(size).also(requests::readFully).decodeToString()).jsonObject
            val input = MainScreenInput().also { latest = it }
            worker.execute {
                val facts = input.execute(request).toString().encodeToByteArray()
                answers.writeInt(facts.size)
                answers.write(facts)
                answers.writeInt(0)
                answers.flush()
            }
        }
        latest?.stop()
        worker.shutdown()
        worker.awaitTermination(LEAVE_MS, TimeUnit.MILLISECONDS)
        exitProcess(0)
    }

    private const val MAX_REQUEST_BYTES = 65_536
    private const val LEAVE_MS = 4_000L
    private const val IDLE_MS = 90_000
}
