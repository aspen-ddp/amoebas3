package io.github.aspen_ddp.amoebas3.service

/** Another service already has the name */
case class ServiceNameTaken(name: String) extends Exception(s"An amoebas3 service named $name already exists")

/** The service lacks one of the trees every service has: an earlier amoebas3 created it */
case class ServiceOutdated(name: String) extends Exception(s"The amoebas3 service $name was created by an earlier " +
  "version, whose format this one does not read. Create a new service, under another name, with service-create")

/** No service has the name */
case class NoSuchService(name: String) extends Exception(s"No amoebas3 service is named $name")
