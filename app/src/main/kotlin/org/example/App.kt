package org.example

import io.ktor.http.*
import io.ktor.http.content.*
import io.ktor.serialization.kotlinx.json.*
import io.ktor.server.application.*
import io.ktor.server.engine.*
import io.ktor.server.netty.*
import io.ktor.server.plugins.contentnegotiation.*
import io.ktor.server.plugins.requestvalidation.RequestValidation
import io.ktor.server.request.*
import io.ktor.server.response.*
import io.ktor.server.routing.*
import io.ktor.utils.io.jvm.javaio.*
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import org.jetbrains.exposed.v1.jdbc.Database
import org.jetbrains.exposed.v1.jdbc.SchemaUtils
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import java.io.File

@Serializable
data class JobStatusResponse(
    val id: String,
    val state: JobState,
    val processedCount: Int,
    val errorCount: Int,
    val errorMessage: String? = null,
    val durationMs: Long? = null
)

fun main() {
    embeddedServer(Netty, port = 8080) {
        install(ContentNegotiation) {
            json(Json {
                prettyPrint = true
            })
        }
        Database.connect(
            url = "jdbc:postgresql://localhost:5432/person",
            driver = "org.postgresql.Driver",
            user = "postgres",
            password = "postgres"
        )
        transaction {
            SchemaUtils.drop(PersonModel)
            SchemaUtils.create(PersonModel)
            // não espera a gravação em disco terminar
            // melhora a desempenho de escrita
            exec("SET synchronous_commit = OFF")
        }
        configureRouting()
    }.start(wait = true)
}

fun Application.configureRouting() {
    routing {
        post("/upload-csv") {
            var tempFile: File? = null
            try {
                val multipart = call.receiveMultipart(formFieldLimit = 80 * 1024L * 1024L)
                multipart.forEachPart { part ->
                    if (part is PartData.FileItem) {
                        // Cria arquivo temporário
                        val ext = File(part.originalFileName ?: "file.csv").extension
                        tempFile = File.createTempFile("upload-", ".$ext")
                        // Streaming do Network -> Disk (Sem carregar tudo na RAM)
                        part.provider().copyTo(tempFile!!.outputStream())
                    }
                    part.dispose()
                }

                if (tempFile == null) {
                    call.respond(HttpStatusCode.BadRequest, "Arquivo obrigatório")
                    return@post
                }

                // Configurar Estratégias (Injeção de Dependência Manual)
                val personRepository = PersonRepository()
                // 1. Defino a Origem
                val source = CsvFileDataSource(tempFile)
                // 2. Defino o Processador
                val processor = DoNothingWithDelayPersonProcessor(2)
                // 2. Defino o Destino
                val sink = DatabasePersonSink(personRepository)

                // 3. Delegar para o Motor
                val jobId = JobDispatcher.submit(source, processor, sink, 5000)

                call.respond(HttpStatusCode.Accepted, mapOf(
                    "statusUrl" to "/status/$jobId",
                    "info" to "Processamento iniciado"
                ))
            } catch (e: Exception) {
                tempFile?.delete() // Limpa se der erro no upload
                call.respond(HttpStatusCode.InternalServerError, "Erro no upload: ${e.message}")
            }
        }

        // Endpoint 2: Polling de Status
        get("/status/{id}") {
            val id = call.parameters["id"]
            if (id == null) {
                call.respond(HttpStatusCode.BadRequest)
                return@get
            }
            val status = JobDispatcher.getStatus(id)
            if (status != null) call.respond(status)
            else call.respond(HttpStatusCode.NotFound, "Job não encontrado")
        }
    }
}
