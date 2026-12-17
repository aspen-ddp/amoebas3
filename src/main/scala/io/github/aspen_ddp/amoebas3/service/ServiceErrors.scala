package io.github.aspen_ddp.amoebas3.service

/** Another service already has the name */
case class ServiceNameTaken(name: String) extends Exception(s"An amoebas3 service named $name already exists")

/** No service has the name */
case class NoSuchService(name: String) extends Exception(s"No amoebas3 service is named $name")
