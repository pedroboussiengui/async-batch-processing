package org.example

import kotlinx.serialization.Serializable
import org.jetbrains.exposed.v1.core.Table

@Serializable
data class Person(
    val id: Long,
    val fistName: String,
    val lastName: String,
    val email: String,
    val gender: String
)

fun parseLine(line: String): Person? {
    val parts = line.split(",")
    return if (parts.size >= 5) {
        Person(
            id = parts[0].trim().toLong(),
            fistName = parts[1].trim(),
            lastName = parts[2].trim(),
            email = parts[3].trim(),
            gender = parts[4].trim()
        )
    } else null
}

object PersonModel : Table("person") {
    val id = long("id")
    val firstName = varchar("first_name", 255)
    val lastName = varchar("last_name", 255)
    val email = varchar("email", 255)
    val gender = varchar("gender", 50)

    override val primaryKey = PrimaryKey(id)
}

