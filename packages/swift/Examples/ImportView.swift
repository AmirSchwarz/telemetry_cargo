import SwiftUI
import Telemetry

struct ImportView: View {
    let telemetry: Telemetry
    let importDocument: @Sendable () throws -> Void
    @State private var status = ""

    var body: some View {
        VStack {
            Button("Import document") {
                Task {
                    status = await Task.detached {
                        do {
                            try importDocument()
                            return "Imported"
                        } catch {
                            try? telemetry.reportError(
                                ErrorReport(
                                    code: "import.failed",
                                    component: "documents",
                                    operation: "import",
                                    recoverability: .recoverable
                                ),
                                frames: StackFrame.captureCurrent()
                            )
                            return "Import failed"
                        }
                    }.value
                }
            }
            Text(status)
        }
    }
}
