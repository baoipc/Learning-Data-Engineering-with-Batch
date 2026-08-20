# ============================================================
# main.tf - Blueprint provision Amazon MSK cluster cho pipeline nay.
#
# LUU Y: day la SKELETON tham khao, KHONG chay "terraform apply" trong
# qua trinh demo/hoc tap -- se ton phi AWS that. Muc dich la the hien cau
# truc IaC dung chuan, khong phai de deploy ngay.
# ============================================================

terraform {
  required_version = ">= 1.5"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }

  # San xuat that nen dung remote backend (S3 + DynamoDB lock) thay vi
  # luu state file local -- tranh mat state, tranh 2 nguoi apply cung luc.
  # backend "s3" {
  #   bucket         = "your-terraform-state-bucket"
  #   key            = "streaming-pipeline/terraform.tfstate"
  #   region         = "ap-southeast-1"
  #   dynamodb_table = "terraform-locks"
  #   encrypt        = true
  # }
}

provider "aws" {
  region = var.aws_region
}

# ------------------------------------------------------------
# Amazon MSK Cluster - thay the cho Kafka container local
# ------------------------------------------------------------
resource "aws_msk_cluster" "streaming_pipeline" {
  cluster_name           = "${var.project_name}-${var.environment}"
  kafka_version           = "3.5.1"
  number_of_broker_nodes  = var.broker_count  # >= 3 cho production that (HA)

  broker_node_group_info {
    instance_type   = var.broker_instance_type
    client_subnets  = var.subnet_ids
    security_groups = [aws_security_group.msk_sg.id]

    storage_info {
      ebs_storage_info {
        volume_size = var.broker_ebs_volume_size_gb
      }
    }
  }

  encryption_info {
    encryption_in_transit {
      client_broker = "TLS"       # bat buoc ma hoa - khac voi PLAINTEXT o local demo
      in_cluster    = true
    }
  }

  # Log broker ra CloudWatch de debug, khac voi chi xem "docker compose logs" o local
  logging_info {
    broker_logs {
      cloudwatch_logs {
        enabled   = true
        log_group = aws_cloudwatch_log_group.msk_logs.name
      }
    }
  }

  tags = {
    Project     = var.project_name
    Environment = var.environment
    ManagedBy   = "terraform"
  }
}

resource "aws_cloudwatch_log_group" "msk_logs" {
  name              = "/msk/${var.project_name}-${var.environment}"
  retention_in_days = 14
}

# ------------------------------------------------------------
# Security Group - chi cho phep truy cap tu VPC noi bo, khong public
# (khac voi local demo dang mo port 9092 ra localhost khong han che)
# ------------------------------------------------------------
resource "aws_security_group" "msk_sg" {
  name_prefix = "${var.project_name}-msk-"
  vpc_id      = var.vpc_id

  ingress {
    description = "Kafka broker access tu trong VPC"
    from_port   = 9092
    to_port     = 9098
    protocol    = "tcp"
    cidr_blocks = [var.vpc_cidr]
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = {
    Project = var.project_name
  }
}

# ------------------------------------------------------------
# Outputs - de script/CI khac lay bootstrap servers ma khong hardcode
# ------------------------------------------------------------
output "msk_bootstrap_brokers_tls" {
  description = "Bootstrap broker string (TLS) - dung cho producer/consumer that"
  value       = aws_msk_cluster.streaming_pipeline.bootstrap_brokers_tls
}
