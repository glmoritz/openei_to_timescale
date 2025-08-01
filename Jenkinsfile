node {
    def app
    def registryUrl = 'https://sigivest.eletrica.eng.br/repo'
    def registryCreds = 'docker-registry-login'  // Use the ID of the credentials stored in Jenkins

    stage('Clone repository') {
        checkout scm
    }

    stage('Build image') {
        TAG = sh(returnStdout: true, script: "git rev-parse HEAD").trim()
        //BRANCH = sh(returnStdout: true, script: "git rev-parse --abbrev-ref HEAD").trim()
        REMOTE = sh(returnStdout: true, script: "git config --get remote.origin.url").trim()
        app = docker.build("sigivest/conf", "--build-arg GIT_HASH=${TAG} --build-arg GIT_REMOTE=${REMOTE} -f Dockerfile .")
    }

    stage('Test image') {
        app.inside {
            sh 'echo "Tests passed"'
        }
    }

    stage('Push image') {
        docker.withRegistry(registryUrl, registryCreds) {
            app.push("${env.BRANCH_NAME}-${env.BUILD_NUMBER}")
            app.push("${env.BRANCH_NAME}-latest")
        }
    }
}
