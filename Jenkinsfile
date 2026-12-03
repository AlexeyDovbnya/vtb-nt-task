pipeline {
    agent any

    parameters {
        string(name: 'STEP_SEC', defaultValue: '30', description: 'Длительность одной ступени, сек (300 = полный тест)')
        string(name: 'KAFKA_BOOTSTRAP', defaultValue: 'kafka:29092', description: 'Адрес Kafka из сети Docker')
    }

    stages {
        stage('Gatling') {
            steps {
                dir('gatling') {
                    sh 'chmod +x mvnw'
                    sh "./mvnw -B gatling:test -Dgatling.simulationClass=example.KafkaSimulation -DstepSec=${params.STEP_SEC} -Dkafka.bootstrap=${params.KAFKA_BOOTSTRAP}"
                }
            }
        }
    }

    post {
        always {
            // свежий отчёт копируем в папку с постоянным именем
            sh '''
                rm -rf gatling-report
                LAST=$(ls -td gatling/target/gatling/*/ 2>/dev/null | head -1)
                if [ -n "$LAST" ]; then cp -r "$LAST" gatling-report; fi
            '''
            publishHTML(target: [
                reportDir: 'gatling-report',
                reportFiles: 'index.html',
                reportName: 'Gatling report',
                keepAll: true,
                alwaysLinkToLastBuild: true,
                allowMissing: true
            ])
        }
    }
}