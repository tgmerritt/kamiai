import Foundation

#if canImport(FoundationModels)
import FoundationModels
#endif

// Availability codes matching `AppleAvailability` in src/apple_fm.rs.
private let availAvailable: Int32 = 0
private let availOsTooOld: Int32 = 1
private let availDeviceNotEligible: Int32 = 2
private let availIntelligenceDisabled: Int32 = 3
private let availModelNotReady: Int32 = 4
private let availUnavailable: Int32 = 5

// Error codes mapped in src/apple_fm.rs.
private let errOk: Int32 = 0
private let errUnavailable: Int32 = 1
private let errContextTooLarge: Int32 = 2
private let errRateLimited: Int32 = 3
private let errCancelled: Int32 = 4
private let errRefusal: Int32 = 5
private let errProvider: Int32 = 6

public typealias KamiaiChunkCallback = @convention(c) (
    UnsafePointer<CChar>?,
    UnsafeMutableRawPointer?
) -> Void

private final class CancelBox: @unchecked Sendable {
    private let lock = NSLock()
    private var cancelled = false
    private var task: Task<Void, Never>?

    func setTask(_ newTask: Task<Void, Never>) {
        lock.lock()
        task = newTask
        let shouldCancel = cancelled
        lock.unlock()
        if shouldCancel {
            newTask.cancel()
        }
    }

    func cancel() {
        lock.lock()
        cancelled = true
        let active = task
        lock.unlock()
        active?.cancel()
    }

    func isCancelled() -> Bool {
        lock.lock()
        let c = cancelled
        lock.unlock()
        return c
    }
}

private final class ResultBox: @unchecked Sendable {
    private let lock = NSLock()
    var text: String = ""
    var errorCode: Int32 = errOk
    var errorMessage: String = ""

    func setSuccess(_ value: String) {
        lock.lock()
        text = value
        errorCode = errOk
        errorMessage = ""
        lock.unlock()
    }

    func setError(code: Int32, message: String) {
        lock.lock()
        text = ""
        errorCode = code
        errorMessage = message
        lock.unlock()
    }

    func snapshot() -> (String, Int32, String) {
        lock.lock()
        defer { lock.unlock() }
        return (text, errorCode, errorMessage)
    }
}

private struct BridgeMessage: Decodable {
    let role: String
    let text: String
}

private struct BridgeRequest: Decodable {
    let system: String
    let messages: [BridgeMessage]
    let max_tokens: Int
    let json_schema: String?
    let stream: Bool
}

private func dupCString(_ string: String) -> UnsafeMutablePointer<CChar>? {
    return strdup(string)
}

@_cdecl("kamiai_apple_fm_availability")
public func kamiaiAppleFmAvailability() -> Int32 {
    #if canImport(FoundationModels)
    if #available(macOS 26.0, *) {
        let model = SystemLanguageModel.default
        switch model.availability {
        case .available:
            return availAvailable
        case .unavailable(let reason):
            switch reason {
            case .deviceNotEligible:
                return availDeviceNotEligible
            case .appleIntelligenceNotEnabled:
                return availIntelligenceDisabled
            case .modelNotReady:
                return availModelNotReady
            @unknown default:
                return availUnavailable
            }
        }
    }
    return availOsTooOld
    #else
    return availUnavailable
    #endif
}

@_cdecl("kamiai_apple_fm_context_size")
public func kamiaiAppleFmContextSize() -> Int64 {
    #if canImport(FoundationModels)
    if #available(macOS 26.0, *) {
        // Set by build.rs: the SDK does not know this property before Xcode 26.4.
        #if KAMIAI_SDK_26_4
        return Int64(SystemLanguageModel.default.contextSize)
        #endif
    }
    #endif
    return 0
}

@_cdecl("kamiai_apple_fm_cancel_handle_create")
public func kamiaiAppleFmCancelHandleCreate() -> UnsafeMutableRawPointer {
    let box = CancelBox()
    return Unmanaged.passRetained(box).toOpaque()
}

@_cdecl("kamiai_apple_fm_cancel_handle_cancel")
public func kamiaiAppleFmCancelHandleCancel(_ ptr: UnsafeMutableRawPointer) {
    let box = Unmanaged<CancelBox>.fromOpaque(ptr).takeUnretainedValue()
    box.cancel()
}

@_cdecl("kamiai_apple_fm_cancel_handle_destroy")
public func kamiaiAppleFmCancelHandleDestroy(_ ptr: UnsafeMutableRawPointer) {
    Unmanaged<CancelBox>.fromOpaque(ptr).release()
}

@_cdecl("kamiai_apple_fm_free_string")
public func kamiaiAppleFmFreeString(_ ptr: UnsafeMutablePointer<CChar>?) {
    guard let ptr else { return }
    free(ptr)
}

#if canImport(FoundationModels)
@available(macOS 26.0, *)
private func buildDynamicSchema(name: String, from raw: Any) -> DynamicGenerationSchema? {
    guard let dict = raw as? [String: Any] else { return nil }
    let description = dict["description"] as? String

    if let enumValues = dict["enum"] as? [Any] {
        let choices = enumValues.compactMap { $0 as? String }
        if !choices.isEmpty {
            return DynamicGenerationSchema(name: name, description: description, anyOf: choices)
        }
    }

    let typeValue = dict["type"] as? String
    switch typeValue {
    case "string":
        return DynamicGenerationSchema(type: String.self)
    case "integer":
        return DynamicGenerationSchema(type: Int.self)
    case "number":
        return DynamicGenerationSchema(type: Double.self)
    case "boolean":
        return DynamicGenerationSchema(type: Bool.self)
    case "array":
        guard let itemRaw = dict["items"],
              let itemSchema = buildDynamicSchema(name: "\(name)Item", from: itemRaw)
        else {
            return nil
        }
        return DynamicGenerationSchema(arrayOf: itemSchema)
    case "object", nil:
        guard let propsDict = dict["properties"] as? [String: Any] else {
            return nil
        }
        let requiredSet = Set((dict["required"] as? [String]) ?? [])
        var properties: [DynamicGenerationSchema.Property] = []
        for key in propsDict.keys.sorted() {
            guard let propRaw = propsDict[key],
                  let propSchema = buildDynamicSchema(name: "\(name)_\(key)", from: propRaw)
            else {
                return nil
            }
            let propDesc = (propRaw as? [String: Any])?["description"] as? String
            properties.append(
                DynamicGenerationSchema.Property(
                    name: key,
                    description: propDesc,
                    schema: propSchema,
                    isOptional: !requiredSet.contains(key)
                )
            )
        }
        return DynamicGenerationSchema(
            name: name,
            description: description,
            properties: properties
        )
    default:
        return nil
    }
}

@available(macOS 26.0, *)
private func buildGenerationSchema(from jsonString: String) -> GenerationSchema? {
    guard let data = jsonString.data(using: .utf8),
          let raw = try? JSONSerialization.jsonObject(with: data),
          let root = buildDynamicSchema(name: "Answer", from: raw)
    else {
        return nil
    }
    return try? GenerationSchema(root: root, dependencies: [])
}

@available(macOS 26.0, *)
private func buildPrompt(messages: [BridgeMessage], schemaFallback: String?) -> String {
    var lines: [String] = []
    if messages.count == 1 && messages[0].role.lowercased() == "user" {
        lines.append(messages[0].text)
    } else {
        for msg in messages {
            let label = msg.role.lowercased() == "assistant" ? "Assistant" : "User"
            lines.append("\(label): \(msg.text)")
        }
    }
    if let schemaFallback {
        lines.append("Respond with a single JSON object matching this schema:\n\(schemaFallback)")
    }
    return lines.joined(separator: "\n\n")
}

@available(macOS 26.0, *)
private func mapError(_ error: Error) -> (Int32, String) {
    if error is CancellationError {
        return (errCancelled, "request cancelled")
    }
    // Set by build.rs: the SDK of Xcode 26 does not know these types.
    #if KAMIAI_SDK_27
    if #available(macOS 27.0, *) {
        if let lmErr = error as? LanguageModelError {
            switch lmErr {
            case .contextSizeExceeded(let ctx):
                return (errContextTooLarge, ctx.debugDescription)
            case .rateLimited(let rl):
                return (errRateLimited, rl.debugDescription)
            case .guardrailViolation(let gv):
                return (errRefusal, gv.debugDescription)
            case .refusal(let ref):
                return (errRefusal, ref.debugDescription)
            default:
                return (errProvider, String(describing: lmErr))
            }
        }
        if let sessErr = error as? LanguageModelSession.Error {
            switch sessErr {
            case .concurrentRequests:
                return (errRateLimited, sessErr.localizedDescription)
            case .transcriptMutationWhileResponding:
                return (errRateLimited, sessErr.localizedDescription)
            @unknown default:
                return (errProvider, String(describing: sessErr))
            }
        }
        if let sysErr = error as? SystemLanguageModel.Error {
            return (errUnavailable, String(describing: sysErr))
        }
    }
    #endif
    if let genErr = error as? LanguageModelSession.GenerationError {
        switch genErr {
        case .exceededContextWindowSize(let ctx):
            return (errContextTooLarge, ctx.debugDescription)
        case .assetsUnavailable(let ctx):
            return (errUnavailable, ctx.debugDescription)
        case .guardrailViolation(let ctx):
            return (errRefusal, ctx.debugDescription)
        case .rateLimited(let ctx), .concurrentRequests(let ctx):
            return (errRateLimited, ctx.debugDescription)
        case .refusal(_, let ctx):
            return (errRefusal, ctx.debugDescription)
        case .unsupportedGuide(let ctx), .unsupportedLanguageOrLocale(let ctx), .decodingFailure(let ctx):
            return (errProvider, ctx.debugDescription)
        @unknown default:
            return (errProvider, String(describing: genErr))
        }
    }
    return (errProvider, error.localizedDescription)
}
#endif

@_cdecl("kamiai_apple_fm_infer")
public func kamiaiAppleFmInfer(
    _ requestJson: UnsafePointer<CChar>?,
    _ cancelHandle: UnsafeMutableRawPointer?,
    _ chunkCb: KamiaiChunkCallback?,
    _ chunkUserData: UnsafeMutableRawPointer?,
    _ outErrorCode: UnsafeMutablePointer<Int32>?
) -> UnsafeMutablePointer<CChar>? {
    #if canImport(FoundationModels)
    guard #available(macOS 26.0, *) else {
        outErrorCode?.pointee = errUnavailable
        return dupCString("macOS 26.0 or newer is required for Apple Foundation Models")
    }
    guard let requestJson else {
        outErrorCode?.pointee = errProvider
        return dupCString("missing request JSON")
    }
    let jsonStr = String(cString: requestJson)
    guard let data = jsonStr.data(using: .utf8),
          let req = try? JSONDecoder().decode(BridgeRequest.self, from: data)
    else {
        outErrorCode?.pointee = errProvider
        return dupCString("invalid request JSON")
    }

    let cancelBox = cancelHandle.map { Unmanaged<CancelBox>.fromOpaque($0).takeUnretainedValue() }
    if cancelBox?.isCancelled() == true {
        outErrorCode?.pointee = errCancelled
        return dupCString("request cancelled")
    }

    let model = SystemLanguageModel.default
    guard model.availability == .available else {
        outErrorCode?.pointee = errUnavailable
        return dupCString("Apple Foundation Models is not available")
    }

    let sem = DispatchSemaphore(value: 0)
    let resultBox = ResultBox()
    let maxRespTokens: Int? = req.max_tokens > 0 ? req.max_tokens : nil
    let options = GenerationOptions(maximumResponseTokens: maxRespTokens)
    let instructions: String? = req.system.isEmpty ? nil : req.system
    let callbackPtr = chunkCb
    let callbackUserData = chunkUserData

    let task = Task<Void, Never> {
        defer { sem.signal() }
        do {
            try Task.checkCancellation()
            let session = LanguageModelSession(model: model, instructions: instructions)

            if let schemaStr = req.json_schema, !schemaStr.isEmpty {
                if let genSchema = buildGenerationSchema(from: schemaStr) {
                    let prompt = buildPrompt(messages: req.messages, schemaFallback: nil)
                    do {
                        let response = try await session.respond(
                            to: prompt,
                            schema: genSchema,
                            includeSchemaInPrompt: true,
                            options: options
                        )
                        try Task.checkCancellation()
                        resultBox.setSuccess(response.content.jsonString)
                        return
                    } catch is CancellationError {
                        resultBox.setError(code: errCancelled, message: "request cancelled")
                        return
                    } catch {
                        // Fall through to prompt-shaped JSON if guided generation rejects the schema.
                    }
                }
                try Task.checkCancellation()
                let fallbackPrompt = buildPrompt(messages: req.messages, schemaFallback: schemaStr)
                let fallbackResponse = try await session.respond(to: fallbackPrompt, options: options)
                try Task.checkCancellation()
                resultBox.setSuccess(fallbackResponse.content)
                return
            }

            let prompt = buildPrompt(messages: req.messages, schemaFallback: nil)
            if req.stream, let cb = callbackPtr {
                var emitted = ""
                let stream = session.streamResponse(to: prompt, options: options)
                for try await snapshot in stream {
                    try Task.checkCancellation()
                    let current = snapshot.content
                    if current.count > emitted.count, current.hasPrefix(emitted) {
                        let delta = String(current.dropFirst(emitted.count))
                        emitted = current
                        delta.withCString { cDelta in
                            cb(cDelta, callbackUserData)
                        }
                    } else if current != emitted {
                        emitted = current
                    }
                }
                resultBox.setSuccess(emitted)
            } else {
                let response = try await session.respond(to: prompt, options: options)
                try Task.checkCancellation()
                resultBox.setSuccess(response.content)
            }
        } catch {
            if cancelBox?.isCancelled() == true {
                resultBox.setError(code: errCancelled, message: "request cancelled")
            } else {
                let (code, msg) = mapError(error)
                resultBox.setError(code: code, message: msg)
            }
        }
    }

    cancelBox?.setTask(task)
    sem.wait()

    let (text, code, msg) = resultBox.snapshot()
    outErrorCode?.pointee = code
    if code == errOk {
        return dupCString(text)
    } else {
        return dupCString(msg)
    }
    #else
    outErrorCode?.pointee = errUnavailable
    return dupCString("FoundationModels SDK was not available at build time")
    #endif
}
