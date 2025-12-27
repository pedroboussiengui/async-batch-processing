package org.example

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.jetbrains.exposed.v1.jdbc.batchInsert
import org.jetbrains.exposed.v1.jdbc.insert
import org.jetbrains.exposed.v1.jdbc.selectAll
import org.jetbrains.exposed.v1.jdbc.transactions.transaction

class PersonRepository {

    suspend fun insert(person: Person) {
        withContext(Dispatchers.IO) {
            transaction {
                PersonModel.insert {
                    it[id] = person.id
                    it[firstName] = person.fistName
                    it[lastName] = person.lastName
                    it[gender] = person.gender
                    it[email] = person.email
                }
            }
        }
    }

//    suspend fun insertMany(people: List<Person>) {
//        withContext(Dispatchers.IO) {
//            transaction {
//                people.forEach { person ->
//                    PersonModel.insert {
//                        it[id] = person.id
//                        it[firstName] = person.fistName
//                        it[lastName] = person.lastName
//                        it[gender] = person.gender
//                        it[email] = person.email
//                    }
//                }
//            }
//        }
//    }

    suspend fun insertMany(people: List<Person>) {
        withContext(Dispatchers.IO) {
            transaction {
                PersonModel.batchInsert(
                    data = people,
                    ignore = true // <- ESSENCIAL
                ) { person ->
                    this[PersonModel.id] = person.id
                    this[PersonModel.firstName] = person.fistName
                    this[PersonModel.lastName] = person.lastName
                    this[PersonModel.gender] = person.gender
                    this[PersonModel.email] = person.email
                }
            }
        }
    }

    suspend fun existsByEmail(email: String): Boolean {
        return withContext(Dispatchers.IO) {
            transaction {
                PersonModel.selectAll().where { PersonModel.email eq email }.any()
            }
        }
    }

}