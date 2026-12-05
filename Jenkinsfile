pipeline {
  agent any
  stages {
    stage('Checkout') { steps { checkout scm } }
    stage('Test')     { steps { echo 'Run unit tests here (pytest)' } }
    stage('Deploy')   { steps { echo 'Deploy to Databricks (bundle deploy)' } }
    stage('Run')      { steps { echo 'Trigger the orders job' } }
  }
}
