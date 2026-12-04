import CTelemetry
import Foundation

public enum TelemetryFailure: Error {
    case native(Int32)
    case closed
    case emptyNativeResponse
}

public enum ErrorSeverity: String, Codable, Sendable {
    case error, critical, fatal
}

public enum Recoverability: String, Codable, Sendable {
    case unknown, recoverable, unrecoverable
}

public struct ErrorReport: Codable, Sendable {
    public let code: String
    public let component: String
    public let operation: String
    public let severity: ErrorSeverity
    public let recoverability: Recoverability

    public init(
        code: String,
        component: String,
        operation: String,
        severity: ErrorSeverity = .error,
        recoverability: Recoverability = .unknown
    ) {
        self.code = code
        self.component = component
        self.operation = operation
        self.severity = severity
        self.recoverability = recoverability
    }
}

public struct StackFrame: Sendable {
    public let symbol: String
    public let sourceFile: String?
    public let line: UInt32?

    public init(symbol: String, sourceFile: String? = nil, line: UInt32? = nil) {
        self.symbol = symbol
        self.sourceFile = sourceFile
        self.line = line
    }

    /// Capture the current call site. Pass frames from the failure site when they are available.
    public static func captureCurrent() -> [StackFrame] {
        Thread.callStackSymbols.dropFirst().prefix(32).compactMap { raw in
            let fields = raw.split(whereSeparator: \.isWhitespace)
            guard let address = fields.firstIndex(where: { $0.hasPrefix("0x") }),
                  address + 1 < fields.count else { return nil }
            let frame = StackFrame(symbol: String(fields[address + 1]))
            return frame.canonical == nil ? nil : frame
        }
    }

    fileprivate var canonical: String? {
        guard symbol.utf8.count <= 128,
              !symbol.hasPrefix("0x"),
              symbol.utf8.contains(where: isASCIILetter),
              symbol.utf8.allSatisfy({ isASCIIAlphanumeric($0) || symbolPunctuation.contains($0) })
        else { return nil }
        guard let file = sourceFile, let line, line > 0 else { return "at \(symbol)" }
        let name = file.split(whereSeparator: { $0 == "/" || $0 == "\\" }).last
        guard let name, name.utf8.count <= 64,
              let extensionName = name.split(separator: ".").last,
              appleSourceExtensions.contains(extensionName),
              name.utf8.allSatisfy({ isASCIIAlphanumeric($0) || filenamePunctuation.contains($0) })
        else { return "at \(symbol)" }
        return "at \(symbol) (\(name):\(line))"
    }
}

private let symbolPunctuation = Set("_.:$<>{}-".utf8)
private let filenamePunctuation = Set("_.-".utf8)
private let appleSourceExtensions: Set<Substring> = ["swift", "m", "mm", "c", "cc", "cpp", "h", "hpp"]

private func isASCIILetter(_ byte: UInt8) -> Bool {
    (65...90).contains(byte) || (97...122).contains(byte)
}

private func isASCIIAlphanumeric(_ byte: UInt8) -> Bool {
    isASCIILetter(byte) || (48...57).contains(byte)
}

private func canonicalStack(_ frames: [StackFrame]) -> String? {
    var stack = ""
    var count = 0
    for frame in frames.prefix(64) {
        guard let line = frame.canonical else { continue }
        let separator = stack.isEmpty ? "" : "\n"
        guard count < 32, stack.utf8.count + separator.utf8.count + line.utf8.count <= 4096 else {
            break
        }
        stack += separator + line
        count += 1
    }
    return stack.isEmpty ? nil : stack
}

public enum CrashRecovery: Sendable {
    case uploaded
    case discarded
}

/// A serialized wrapper over the shared SDK. Run consent changes and flushes off the main actor.
public final class Telemetry: @unchecked Sendable {
    private let lock = NSLock()
    private var handle: UInt64 = 0

    public init(configuration: Data) throws {
        let status = configuration.withUnsafeBytes { bytes in
            telemetry_v1_init(bytes.bindMemory(to: UInt8.self).baseAddress, bytes.count, &handle)
        }
        guard status == 0 else { throw TelemetryFailure.native(status) }
    }

    deinit { try? close() }

    public func close() throws {
        lock.lock()
        defer { lock.unlock() }
        guard handle != 0 else { return }
        let retired = handle
        handle = 0
        let status = telemetry_v1_destroy(retired)
        guard status == 0 else { throw TelemetryFailure.native(status) }
    }

    public func command(_ request: Data) throws -> Data {
        lock.lock()
        defer { lock.unlock() }
        guard handle != 0 else { throw TelemetryFailure.closed }
        var result = TelemetryBuffer(data: nil, len: 0)
        let status = request.withUnsafeBytes { bytes in
            telemetry_v1_command(
                handle, bytes.bindMemory(to: UInt8.self).baseAddress, bytes.count, &result
            )
        }
        defer {
            if result.data != nil { telemetry_v1_buffer_free(result) }
        }
        guard status == 0 else { throw TelemetryFailure.native(status) }
        guard let pointer = result.data, result.len > 0 else { throw TelemetryFailure.emptyNativeResponse }
        return Data(bytes: pointer, count: result.len)
    }

    public func setExtendedSupport(_ enabled: Bool) throws {
        _ = try command(JSONEncoder().encode(ConsentCommand(enabled: enabled)))
    }

    public func reportError(_ report: ErrorReport, frames: [StackFrame]) throws {
        let stack = canonicalStack(frames)
        let op = stack == nil ? "report_error" : "report_error_with_stack"
        _ = try command(JSONEncoder().encode(ReportCommand(op: op, report: report, stacktrace: stack)))
    }

    /// Import symbolized frames from an app-managed crash reporter after relaunch.
    /// Keep the same v4 UUID until this returns. Delete the pending record on either returned outcome.
    public func recoverCrash(
        _ report: ErrorReport,
        eventID: UUID,
        occurredAtMilliseconds: UInt64,
        appID: String,
        priorAppVersion: String,
        frames: [StackFrame],
        timeoutMillis: UInt64 = 2_000
    ) throws -> CrashRecovery {
        let occurrence = Occurrence(
            event_id: eventID.uuidString.lowercased(),
            occurred_at: occurredAtMilliseconds,
            app_id: appID,
            app_version: priorAppVersion
        )
        let request = RecoveryCommand(
            report: report, occurrence: occurrence, stacktrace: canonicalStack(frames)
        )
        let response = try command(JSONEncoder().encode(request))
        let reply = try JSONDecoder().decode(RecoveryReply.self, from: response)
        guard reply.queued else { return .discarded }
        try flush(timeoutMillis: timeoutMillis)
        return .uploaded
    }

    public func flush(timeoutMillis: UInt64 = 2_000) throws {
        _ = try command(JSONEncoder().encode(FlushCommand(timeout_ms: timeoutMillis)))
    }
}

private struct ConsentCommand: Encodable {
    let op = "set_consent"
    let category = "extended_support"
    let enabled: Bool
}

private struct ReportCommand: Encodable {
    let op: String
    let report: ErrorReport
    let stacktrace: String?
}

private struct Occurrence: Encodable {
    let event_id: String
    let occurred_at: UInt64
    let app_id: String
    let app_version: String
}

private struct RecoveryCommand: Encodable {
    let op = "report_recovered_crash"
    let report: ErrorReport
    let occurrence: Occurrence
    let stacktrace: String?
}

private struct RecoveryReply: Decodable { let queued: Bool }

private struct FlushCommand: Encodable {
    let op = "flush"
    let timeout_ms: UInt64
}
