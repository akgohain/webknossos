package models.job

import com.scalableminds.util.accesscontext.{DBAccessContext, GlobalAccessContext}
import com.scalableminds.util.geometry.BoundingBox
import com.scalableminds.util.mvc.Formatter
import com.scalableminds.util.objectid.ObjectId
import com.scalableminds.util.time.Instant
import com.scalableminds.util.tools.{Empty, Failure, Fox, FoxImplicits}
import com.scalableminds.webknossos.datastore.rpc.RPC
import com.typesafe.scalalogging.LazyLogging
import mail.{DefaultMails, MailchimpClient, MailchimpTag, Send}
import models.analytics.{AnalyticsService, FailedJobEvent, RunJobEvent}
import models.dataset.{DataStoreDAO, Dataset, DatasetDAO, WKRemoteDataStoreClient}
import models.job.JobCommand.JobCommand
import models.organization.{CreditTransactionService, OrganizationDAO}
import models.team.TeamDAO
import models.user.{MultiUserDAO, User, UserDAO, UserService}
import com.scalableminds.util.tools.Full
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.pattern.after
import play.api.libs.json.{JsArray, JsObject, JsValue, Json}
import security.WkSilhouetteEnvironment
import telemetry.SlackNotificationService
import utils.WkConf

import javax.inject.Inject
import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.sys.process.Process
import java.util.concurrent.Executors
import com.scalableminds.util.tools.TextUtils

class JobService @Inject()(wkConf: WkConf,
                           actorSystem: ActorSystem,
                           userDAO: UserDAO,
                           mailchimpClient: MailchimpClient,
                           multiUserDAO: MultiUserDAO,
                           jobDAO: JobDAO,
                           workerDAO: WorkerDAO,
                           organizationDAO: OrganizationDAO,
                           datasetDAO: DatasetDAO,
                           dataStoreDAO: DataStoreDAO,
                           teamDAO: TeamDAO,
                           defaultMails: DefaultMails,
                           analyticsService: AnalyticsService,
                           userService: UserService,
                           creditTransactionService: CreditTransactionService,
                           wkSilhouetteEnvironment: WkSilhouetteEnvironment,
                           slackNotificationService: SlackNotificationService,
                           rpc: RPC)(implicit ec: ExecutionContext)
    extends FoxImplicits
    with LazyLogging
    with Formatter {

  private val ONE_GIGAVOXEL = math.pow(10, 9)
  private val IMPORT_POLL_INTERVAL = 2.seconds
  private val IMPORT_POLL_TIMEOUT = 3.minutes
  private val localCommands: Set[JobCommand] = Set(JobCommand.delete_segment_from_dataset)
  private val localDeleteSegmentExecutor = Executors.newSingleThreadExecutor()
  private val localDeleteSegmentEc: ExecutionContext =
    ExecutionContext.fromExecutor(localDeleteSegmentExecutor)
  private val deleteLineageTag = "wk_delete_lineage"
  private val deleteInternalTag = "wk_delete_internal"

  private lazy val Mailer =
    actorSystem.actorSelection("/user/mailActor")

  def trackStatusChange(jobBeforeChange: Job, jobAfterChange: Job): Unit =
    if (!jobBeforeChange.isEnded) {
      if (jobAfterChange.state == JobState.SUCCESS) trackNewlySuccessful(jobBeforeChange, jobAfterChange)
      if (jobAfterChange.state == JobState.FAILURE) trackNewlyFailed(jobBeforeChange, jobAfterChange)
    }

  private def trackNewlyFailed(jobBeforeChange: Job, jobAfterChange: Job): Unit = {
    for {
      user <- userDAO.findOne(jobBeforeChange._owner)(GlobalAccessContext)
      multiUser <- multiUserDAO.findOne(user._multiUser)(GlobalAccessContext)
      organization <- organizationDAO.findOne(user._organization)(GlobalAccessContext)
      superUserLabel = if (multiUser.isSuperUser) " (for superuser)" else ""
      _ = analyticsService.track(FailedJobEvent(user, jobBeforeChange.command))
      workflowLink = jobAfterChange.workflowLinkSlackFormatted(wkConf.Http.uri)
      msg = s"Job `${jobBeforeChange._id}` failed${durationLabel(jobAfterChange)}. Command `${jobBeforeChange.command}`, organization: ${organization.name}.$workflowLink"
      _ = logger.warn(msg)
      _ = slackNotificationService.warn(
        s"Failed job$superUserLabel",
        msg
      )
      _ = if (!jobAfterChange.retriedBySuperUser) sendFailedEmailNotification(user, jobAfterChange)
    } yield ()
    ()
  }

  private def durationLabel(job: Job) = {
    val waitLabel = job.waitDuration.map(w => s"waiting ${formatDuration(w)} and running ").getOrElse("")
    job.duration.map(d => s" after $waitLabel${formatDuration(d)}").getOrElse("")
  }

  private def trackNewlySuccessful(jobBeforeChange: Job, jobAfterChange: Job): Unit = {
    for {
      user <- userDAO.findOne(jobBeforeChange._owner)(GlobalAccessContext)
      organization <- organizationDAO.findOne(user._organization)(GlobalAccessContext)
      resultLink = jobAfterChange.resultLinkPublic(organization._id, wkConf.Http.uri)
      resultLinkSlack = jobAfterChange.resultLinkSlackFormatted(organization._id, wkConf.Http.uri)
      workflowLink = jobAfterChange.workflowLinkSlackFormatted(wkConf.Http.uri)
      multiUser <- multiUserDAO.findOne(user._multiUser)(GlobalAccessContext)
      superUserLabel = if (multiUser.isSuperUser) " (for superuser)" else ""
      msg = s"Job `${jobBeforeChange._id}` succeeded${durationLabel(jobAfterChange)}. Command `${jobBeforeChange.command}`, organization: ${organization.name}.$resultLinkSlack$workflowLink"
      _ = logger.info(msg)
      _ = slackNotificationService.success(
        s"Successful job$superUserLabel",
        msg
      )
      _ = sendSuccessEmailNotification(user, jobAfterChange, resultLink.getOrElse(""))
      _ = if (jobAfterChange.command == JobCommand.convert_to_wkw)
        mailchimpClient.tagUser(user, MailchimpTag.HasUploadedOwnDataset)
    } yield ()
    ()
  }

  private def sendSuccessEmailNotification(user: User, job: Job, resultLink: String): Unit =
    for {
      userEmail <- userService.emailFor(user)(GlobalAccessContext)
      datasetName = job.datasetName.getOrElse("")
      genericEmailTemplate = defaultMails.jobSuccessfulGenericMail(user, userEmail, datasetName, resultLink, _, _)
      emailTemplate <- (job.command match {
        case JobCommand.convert_to_wkw =>
          Some(defaultMails.jobSuccessfulUploadConvertMail(user, userEmail, datasetName, resultLink))
        case JobCommand.export_tiff =>
          Some(
            genericEmailTemplate(
              "Tiff Export",
              "Your dataset has been exported as Tiff and is ready for download."
            ))
        case JobCommand.infer_nuclei =>
          Some(
            defaultMails.jobSuccessfulSegmentationMail(user, userEmail, datasetName, resultLink, "Nuclei Segmentation"))
        case JobCommand.infer_neurons =>
          Some(
            defaultMails.jobSuccessfulSegmentationMail(user, userEmail, datasetName, resultLink, "Neuron Segmentation",
            ))
        case JobCommand.materialize_volume_annotation =>
          Some(
            genericEmailTemplate(
              "Volume Annotation Merged",
              "Your volume annotation has been successfully merged with the existing segmentation. The result is available as a new dataset in your dashboard."
            ))
        case JobCommand.compute_mesh_file =>
          Some(
            genericEmailTemplate(
              "Mesh Generation",
              "WEBKNOSSOS created 3D meshes for the whole segmentation layer of your dataset. Load pre-computed meshes by right-clicking any segment and choosing the corresponding option for near instant visualizations."
            ))
        case JobCommand.render_animation =>
          Some(
            genericEmailTemplate(
              "Dataset Animation",
              "Your animation of a WEBKNOSSOS dataset has been successfully created and is ready for download."
            ))
        case _ => None
      }).toFox ?~> "job.emailNotifactionsDisabled"
      // some jobs, e.g. "find largest segment ideas", do not require an email notification
      _ = Mailer ! Send(emailTemplate)
    } yield ()

  private def sendFailedEmailNotification(user: User, job: Job): Unit =
    for {
      userEmail <- userService.emailFor(user)(GlobalAccessContext)
      datasetName = job.datasetName.getOrElse("")
      emailTemplate = job.command match {
        case JobCommand.convert_to_wkw => defaultMails.jobFailedUploadConvertMail(user, userEmail, datasetName)
        case _                         => defaultMails.jobFailedGenericMail(user, userEmail, datasetName, job.command.toString)
      }
      _ = Mailer ! Send(emailTemplate)
    } yield ()

  def cleanUpIfFailed(job: Job): Fox[Unit] =
    if (job.state == JobState.FAILURE && job.command == JobCommand.convert_to_wkw) {
      logger.info(
        s"WKW conversion job ${job._id} failed. Deleting dataset from the database, freeing the directoryName...")
      val commandArgs = job.args.value
      for {
        datasetDirectoryName <- commandArgs.get("dataset_directory_name").map(_.as[String]).toFox
        organizationId <- commandArgs.get("organization_id").map(_.as[String]).toFox
        dataset <- datasetDAO.findOneByDirectoryNameAndOrganization(datasetDirectoryName, organizationId)(
          GlobalAccessContext)
        _ <- datasetDAO.deleteDataset(dataset._id)
      } yield ()
    } else Fox.successful(())

  def publicWrites(job: Job)(implicit ctx: DBAccessContext): Fox[JsValue] =
    for {
      owner <- userDAO.findOne(job._owner) ?~> "user.notFound"
      organization <- organizationDAO.findOne(owner._organization) ?~> "organization.notFound"
      ownerEmail <- userService.emailFor(owner)
      creditTransactionBox <- creditTransactionService.findTransactionOfJob(job._id).shiftBox
    } yield
      Json.toJson(
        JobCompactInfo(
          id = job._id,
          command = job.command,
          organizationId = organization._id,
          ownerFirstName = owner.firstName,
          ownerLastName = owner.lastName,
          ownerEmail = ownerEmail,
          args = job.args - "webknossos_token" - "user_auth_token",
          state = job.effectiveState,
          returnValue = job.returnValue,
          resultLink = job.constructResultLink(organization._id),
          voxelyticsWorkflowHash = job._voxelyticsWorkflowHash,
          created = job.created,
          started = job.started,
          ended = job.ended,
          costInMilliCredits = creditTransactionBox.toOption.map(t => t.milliCreditDelta * -1) // delta is negative, so cost should be positive.
        )
      )

  // Only seen by the workers
  def parameterWrites(job: Job)(implicit ctx: DBAccessContext): Fox[JsObject] =
    for {
      owner <- userDAO.findOne(job._owner)
      userAuthToken <- Fox.fromFuture(
        wkSilhouetteEnvironment.combinedAuthenticatorService.findOrCreateToken(owner.loginInfo))
    } yield {
      Json.obj(
        "job_id" -> job._id.id,
        "command" -> job.command,
        "job_kwargs" -> (job.args ++ Json.obj("user_auth_token" -> userAuthToken.id))
      )
    }

  def submitJob(command: JobCommand, commandArgs: JsObject, owner: User, dataStoreName: String): Fox[Job] =
    for {
      _ <- Fox.fromBool(wkConf.Features.jobsEnabled || localCommands.contains(command)) ?~> "job.disabled"
      _ <- Fox.assertTrue(jobIsSupportedByAvailableWorkers(command, dataStoreName)) ?~> "job.noWorkerForDatastoreAndJob"
      job = Job(ObjectId.generate, owner._id, dataStoreName, command, commandArgs)
      _ <- jobDAO.insertOne(job)
      _ = analyticsService.track(RunJobEvent(owner, command))
      _ = startLocalJobIfNeeded(job, owner)
    } yield job

  def submitPaidJob(command: JobCommand,
                    commandArgs: JsObject,
                    jobBoundingBox: BoundingBox,
                    creditTransactionComment: String,
                    user: User,
                    datastoreName: String)(implicit ctx: DBAccessContext): Fox[Job] =
    for {
      isTeamManagerOrAdmin <- userService.isTeamManagerOrAdminOfOrg(user, user._organization)
      _ <- Fox.fromBool(isTeamManagerOrAdmin || user.isDatasetManager) ?~> "job.paid.noAdminOrManager"
      costInMilliCredits <- calculateJobCostInMilliCredits(jobBoundingBox, command)
      _ <- Fox.assertTrue(creditTransactionService.hasEnoughCredits(user._organization, costInMilliCredits)) ?~> "job.notEnoughCredits"
      creditTransaction <- creditTransactionService.reserveCredits(user._organization,
                                                                   costInMilliCredits,
                                                                   creditTransactionComment)
      job <- submitJob(command, commandArgs, user, datastoreName).shiftBox.flatMap {
        case Full(job) => Fox.successful(job)
        case _ =>
          creditTransactionService
            .refundTransactionWhenStartingJobFailed(creditTransaction)
            .flatMap(_ => Fox.failure("job.submission.failed"))
      }
      _ <- creditTransactionService.addJobIdToTransaction(creditTransaction, job._id)
    } yield job

  def jobsSupportedByAvailableWorkers(dataStoreName: String): Fox[Set[JobCommand]] =
    for {
      workers <- workerDAO.findAllByDataStore(dataStoreName)
      jobs = if (workers.isEmpty) Set[JobCommand]() else workers.map(_.supportedJobCommands).reduce(_.union(_))
    } yield jobs union localCommands

  private def jobIsSupportedByAvailableWorkers(command: JobCommand, dataStoreName: String): Fox[Boolean] =
    for {
      jobs <- jobsSupportedByAvailableWorkers(dataStoreName)
    } yield jobs.contains(command)

  private def startLocalJobIfNeeded(job: Job, owner: User): Unit =
    if (localCommands.contains(job.command)) {
      Future {
        Await.result(runLocalJob(job, owner).futureBox, Duration.Inf) match {
          case Full(_) => ()
          case f: Failure =>
            logger.error(s"Local job ${job._id} failed: $f")
            Await.result(cleanUpFailedDeleteSegmentJob(job).futureBox, Duration.Inf)
            Await.result(
              updateJobStatusTracked(
                job._id,
                JobStatus(Some(job._id.toString), JobState.FAILURE, None, Some(Instant.now), Some(Instant.now))
              ).futureBox,
              Duration.Inf,
            )
            ()
          case Empty =>
            logger.error(s"Local job ${job._id} failed with empty result.")
            Await.result(cleanUpFailedDeleteSegmentJob(job).futureBox, Duration.Inf)
            Await.result(
              updateJobStatusTracked(
                job._id,
                JobStatus(Some(job._id.toString), JobState.FAILURE, None, Some(Instant.now), Some(Instant.now))
              ).futureBox,
              Duration.Inf,
            )
            ()
        }
      }(localDeleteSegmentEc)
      ()
    } else ()

  private def runLocalJob(job: Job, owner: User): Fox[Unit] =
    job.command match {
      case JobCommand.delete_segment_from_dataset =>
        runDeleteSegmentFromDatasetJob(job, owner)
      case other =>
        Fox.failure(s"No local handler registered for command $other")
    }

  private def updateJobStatusTracked(jobId: ObjectId, status: JobStatus): Fox[Job] =
    for {
      before <- jobDAO.findOne(jobId)(GlobalAccessContext)
      _ <- jobDAO.updateStatus(jobId, status)
      after <- jobDAO.findOne(jobId)(GlobalAccessContext)
      _ = trackStatusChange(before, after)
    } yield after

  private def runDeleteSegmentFromDatasetJob(job: Job, owner: User): Fox[Unit] = {
    val startedAt = Instant.now
    for {
      _ <- updateJobStatusTracked(
        job._id,
        JobStatus(Some(job._id.toString), JobState.STARTED, None, Some(startedAt), None))
      datasetId <- ObjectId.fromString(job.args.value("dataset_id").as[String]) ?~> "job.dataset.notFound"
      requestedDataset <- datasetDAO.findOne(datasetId)(GlobalAccessContext) ?~> "dataset.notFound"
      rootDataset <- resolveDeleteLineageRoot(requestedDataset)
      layerName = job.args.value("layer_name").as[String]
      segmentId = job.args.value("segment_id").as[Long]
      _ <- Fox.fromBool(segmentId > 0) ?~> "job.deleteSegmentFromDataset.invalidSegmentId"
      currentBaseDataset <- resolveCurrentDeleteLineageBase(rootDataset)
      correctedDatasetName = buildCorrectedDatasetName(rootDataset.name, segmentId)
      correctedDirectoryName = generateDirectoryName(correctedDatasetName, job._id)
      copiedDatasetPath <- createCorrectedDatasetCopy(currentBaseDataset, correctedDirectoryName)
      _ <- runDeleteSegmentPython(copiedDatasetPath, layerName, segmentId)
      importedDataset <- importCorrectedDataset(rootDataset, correctedDirectoryName)
      _ <- inheritCorrectedDatasetProperties(importedDataset, rootDataset, currentBaseDataset, correctedDatasetName, segmentId, owner, job)
      _ <- retireSupersededDeleteLineageDatasets(rootDataset, importedDataset)
      _ <- updateJobStatusTracked(
        job._id,
        JobStatus(Some(job._id.toString),
                  JobState.SUCCESS,
                  Some(importedDataset._id.toString),
                  Some(startedAt),
                  Some(Instant.now)))
    } yield ()
  }

  def resolveCurrentDeleteLineageBase(rootDataset: Dataset): Fox[Dataset] =
    for {
      datasets <- datasetDAO.findAllWithSearch(isActiveOpt = None,
                                               isUnreported = None,
                                               organizationIdOpt = Some(rootDataset._organization),
                                               folderIdOpt = None,
                                               uploaderIdOpt = None,
                                               searchQuery = None,
                                               includeSubfolders = true,
                                               limitOpt = None)(GlobalAccessContext)
      latest = datasets
        .filter(ds =>
          ds.isUsable && ds.tags.contains(deleteLineageTag) && ds.tags.contains(deleteRootTag(rootDataset._id)))
        .sortBy(_.created.epochMillis)
        .lastOption
    } yield latest.getOrElse(rootDataset)

  private def resolveDeleteLineageRoot(dataset: Dataset): Fox[Dataset] =
    extractDeleteMetadataValues(dataset, "wk_delete_root_dataset_id").lastOption match {
      case Some(rootId) if rootId != dataset._id.toString =>
        ObjectId.fromString(rootId)
          .flatMap(datasetDAO.findOne(_)(GlobalAccessContext))
          .flatMap(resolveDeleteLineageRoot)
          .orElse(Fox.successful(dataset))
      case _ => Fox.successful(dataset)
    }

  def buildCorrectedDatasetName(rootDatasetName: String, segmentId: Long): String =
    s"$rootDatasetName (corrected)"

  def createCorrectedDatasetCopy(baseDataset: Dataset, correctedDirectoryName: String): Fox[String] = {
    val baseDirectory = wkConf.Datastore.baseDirectory.getOrElse("/webknossos/binaryData")
    val sourcePath = s"$baseDirectory/${baseDataset._organization}/${baseDataset.directoryName}"
    val targetPath = s"$baseDirectory/${baseDataset._organization}/$correctedDirectoryName"
    val command =
      s"""set -euo pipefail; rm -rf "$targetPath"; mkdir -p "$targetPath"; cp -a "$sourcePath/." "$targetPath/""""
    runShellCommand(command).map(_ => targetPath)
  }

  def runDeleteSegmentPython(datasetPath: String, layerName: String, segmentId: Long): Fox[Unit] = {
    val command =
      s"python3 /webknossos/tools/datasets/delete_segment_from_dataset.py --dataset-path '$datasetPath' --layer-name '$layerName' --segment-id '$segmentId'"
    runShellCommand(command)
  }

  def importCorrectedDataset(rootDataset: Dataset, correctedDirectoryName: String): Fox[Dataset] =
    for {
      dataStore <- dataStoreDAO.findOneByName(rootDataset._dataStore.trim)(GlobalAccessContext) ?~> "datastore.notFound"
      dataStoreClient = new WKRemoteDataStoreClient(dataStore, rpc)
      _ <- dataStoreClient.triggerInboxCheckBlocking(Some(rootDataset._organization))
      imported <- waitForImportedDataset(correctedDirectoryName, rootDataset._organization)
      _ <- dataStoreClient.invalidateDatasetInDSCache(imported._id)
    } yield imported

  private def waitForImportedDataset(directoryName: String, organizationId: String): Fox[Dataset] = {
    def recurse(until: Instant): Fox[Dataset] =
      datasetDAO.findOneByDirectoryNameAndOrganization(directoryName, organizationId)(GlobalAccessContext).shiftBox.flatMap {
        case Full(dataset) => Fox.successful(dataset)
        case _ if !until.isPast =>
          Fox
            .fromFuture(after(IMPORT_POLL_INTERVAL, using = actorSystem.scheduler)(Future.successful(())))
            .flatMap(_ => recurse(until))
        case _ => Fox.failure(s"Corrected dataset $directoryName was not imported within $IMPORT_POLL_TIMEOUT")
      }
    recurse(Instant.in(IMPORT_POLL_TIMEOUT))
  }

  def inheritCorrectedDatasetProperties(importedDataset: Dataset,
                                        rootDataset: Dataset,
                                        currentBaseDataset: Dataset,
                                        correctedDatasetName: String,
                                        segmentId: Long,
                                        owner: User,
                                        job: Job): Fox[Unit] = {
    implicit val ctx: DBAccessContext = GlobalAccessContext
    val inheritedTags =
      (rootDataset.tags.filterNot(_.startsWith("wk_delete_root:")) ++ currentBaseDataset.tags.filterNot(
        _.startsWith("wk_delete_root:")).filterNot(_ == deleteInternalTag) ++ List(
        deleteLineageTag,
        deleteInternalTag,
        deleteRootTag(rootDataset._id))).distinct
    val inheritedMetadata = (dropDeleteMetadata(rootDataset.metadata.value.toList) ++ dropDeleteMetadata(
      currentBaseDataset.metadata.value.toList)).distinct ++ List(
      stringMetadata("wk_delete_root_dataset_id", rootDataset._id.toString),
      stringMetadata("wk_delete_parent_dataset_id", currentBaseDataset._id.toString),
      stringMetadata("wk_delete_segment_id", segmentId.toString),
      stringMetadata("wk_delete_job_id", job._id.toString),
      stringMetadata("wk_delete_requested_by", owner._id.toString),
      stringMetadata("wk_delete_requested_at", Instant.now.toString),
    )
    for {
      _ <- datasetDAO.updateFields(importedDataset._id,
                                   rootDataset.description,
                                   Some(correctedDatasetName),
                                   rootDataset.sortingKey,
                                   rootDataset.isPublic,
                                   inheritedTags,
                                   JsArray(inheritedMetadata),
                                   rootDataset._folder)
      _ <- datasetDAO.updateUploader(importedDataset._id, rootDataset._uploader)
      teamIds <- teamDAO.findAllowedTeamIdsForDataset(rootDataset._id)
      _ <- teamDAO.updateAllowedTeamsForDataset(importedDataset._id, teamIds)
    } yield ()
  }

  private def listDeleteLineageDatasets(rootDataset: Dataset): Fox[List[Dataset]] =
    for {
      datasets <- datasetDAO.findAllWithSearch(isActiveOpt = None,
                                               isUnreported = None,
                                               organizationIdOpt = Some(rootDataset._organization),
                                               folderIdOpt = None,
                                               uploaderIdOpt = None,
                                               searchQuery = None,
                                               includeSubfolders = true,
                                               limitOpt = None)(GlobalAccessContext)
    } yield datasets.filter(ds => ds.tags.contains(deleteLineageTag) && ds.tags.contains(deleteRootTag(rootDataset._id)))

  private def retireSupersededDeleteLineageDatasets(rootDataset: Dataset, keptDataset: Dataset): Fox[Unit] =
    for {
      lineageDatasets <- listDeleteLineageDatasets(rootDataset)
      superseded = lineageDatasets.filterNot(_._id == keptDataset._id)
      _ <- Fox.serialCombined(superseded)(retireDeleteLineageDataset(_, rootDataset._dataStore))
    } yield ()

  private def retireDeleteLineageDataset(dataset: Dataset, dataStoreName: String): Fox[Unit] =
    for {
      dataStore <- dataStoreDAO.findOneByName(dataStoreName.trim)(GlobalAccessContext) ?~> "datastore.notFound"
      dataStoreClient = new WKRemoteDataStoreClient(dataStore, rpc)
      _ <- ignoreFailure(dataStoreClient.deleteOnDisk(dataset._id).map(_ => ()))
      _ <- datasetDAO.deleteDataset(dataset._id, onlyMarkAsDeleted = true)
    } yield ()

  private def cleanUpFailedDeleteSegmentJob(job: Job): Fox[Unit] =
    if (job.command != JobCommand.delete_segment_from_dataset) Fox.successful(())
    else {
      val organizationId = job.args.value("organization_id").as[String]
      val baseDirectory = wkConf.Datastore.baseDirectory.getOrElse("/webknossos/binaryData")
      val organizationPath = s"$baseDirectory/$organizationId"
      for {
        _ <- ignoreFailure(
          runShellCommand(
            s"""find "$organizationPath" -maxdepth 1 -mindepth 1 -name '*-${job._id}' -exec rm -rf {} +"""))
        datasets <- datasetDAO.findAllWithSearch(isActiveOpt = None,
                                                 isUnreported = None,
                                                 organizationIdOpt = Some(organizationId),
                                                 folderIdOpt = None,
                                                 uploaderIdOpt = None,
                                                 searchQuery = None,
                                                 includeSubfolders = true,
                                                 limitOpt = None)(GlobalAccessContext)
        failedDatasets = datasets.filter(_.directoryName.endsWith(job._id.toString))
        _ <- Fox.serialCombined(failedDatasets)(dataset => datasetDAO.deleteDataset(dataset._id, onlyMarkAsDeleted = true))
      } yield ()
    }

  private def ignoreFailure(fox: Fox[Unit]): Fox[Unit] =
    fox.shiftBox.flatMap {
      case Full(_) => Fox.successful(())
      case _       => Fox.successful(())
    }

  private def runShellCommand(command: String): Fox[Unit] =
    Fox.fromFuture(Future {
      val exitCode = Process(Seq("bash", "-lc", command)).!
      if (exitCode != 0) throw new IllegalStateException(s"Shell command failed with exit code $exitCode: $command")
      ()
    })

  private def deleteRootTag(rootDatasetId: ObjectId): String = s"wk_delete_root:${rootDatasetId.toString}"

  private def generateDirectoryName(datasetName: String, datasetId: ObjectId): String =
    TextUtils.normalizeStrong(datasetName) match {
      case Some(prefix) => s"$prefix-$datasetId"
      case None         => datasetId.toString
    }

  private def stringMetadata(key: String, value: String): JsValue =
    Json.obj("type" -> "string", "key" -> key, "value" -> value)

  private def dropDeleteMetadata(metadata: List[JsValue]): List[JsValue] =
    metadata.filterNot(obj => (obj \ "key").asOpt[String].exists(_.startsWith("wk_delete_")))

  private def extractDeleteMetadataValues(dataset: Dataset, key: String): Seq[String] =
    dataset.metadata.value.toSeq.flatMap(obj =>
      for {
        metadataKey <- (obj \ "key").asOpt[String]
        metadataValue <- (obj \ "value").asOpt[String]
        if metadataKey == key
      } yield metadataValue)

  def assertBoundingBoxLimits(boundingBox: String, mag: Option[String]): Fox[Unit] =
    for {
      boundingBoxInMag <- BoundingBox.fromLiteralWithMagOpt(boundingBox, mag).toFox ?~> "job.invalidBoundingBoxOrMag"
      _ <- Fox.fromBool(boundingBoxInMag.volume <= wkConf.Features.exportTiffMaxVolumeMVx * 1024 * 1024) ?~> "job.volumeExceeded"
      _ <- Fox.fromBool(boundingBoxInMag.size.maxDim <= wkConf.Features.exportTiffMaxEdgeLengthVx) ?~> "job.edgeLengthExceeded"
    } yield ()

  private def getJobCostInMilliCreditsPerGVx(jobCommand: JobCommand): Fox[Int] =
    jobCommand match {
      case JobCommand.infer_neurons        => Fox.successful(wkConf.Features.neuronInferralCostInMilliCreditsPerGVx)
      case JobCommand.infer_nuclei         => Fox.successful(wkConf.Features.nucleiInferralCostInMilliCreditsPerGVx)
      case JobCommand.infer_mitochondria   => Fox.successful(wkConf.Features.mitochondriaInferralCostInMilliCreditsPerGVx)
      case JobCommand.infer_instances      => Fox.successful(wkConf.Features.instancesInferralCostInMilliCreditsPerGVx)
      case JobCommand.train_neuron_model   => Fox.successful(0)
      case JobCommand.train_instance_model => Fox.successful(0)
      case JobCommand.align_sections       => Fox.successful(wkConf.Features.alignmentCostInMilliCreditsPerGVx)
      case _                               => Fox.failure(s"Unsupported job command $jobCommand")
    }

  def calculateJobCostInMilliCredits(boundingBoxInTargetMag: BoundingBox, jobCommand: JobCommand): Fox[Int] =
    getJobCostInMilliCreditsPerGVx(jobCommand).map(costPerGVx => {
      val volumeInGVx = boundingBoxInTargetMag.volume / ONE_GIGAVOXEL
      val costInMilliCredits = math.ceil(volumeInGVx * costPerGVx).toInt
      math.max(costInMilliCredits, 0)
    })

}
