variable "aws_region" {
  description = "AWS region de deploy (nen chon gan nguoi dung nhat)"
  type        = string
  default     = "ap-southeast-1"  # Singapore - gan Viet Nam
}

variable "project_name" {
  description = "Ten du an, dung de dat ten resource + tag"
  type        = string
  default     = "streaming-pipeline"
}

variable "environment" {
  description = "Moi truong: dev / staging / production"
  type        = string
  default     = "dev"
}

variable "broker_count" {
  description = "So luong Kafka broker. Production that NEN >= 3 de co HA that."
  type        = number
  default     = 3
}

variable "broker_instance_type" {
  description = "Loai instance cho moi broker"
  type        = string
  default     = "kafka.m5.large"
}

variable "broker_ebs_volume_size_gb" {
  description = "Dung luong o dia cho moi broker (GB)"
  type        = number
  default     = 100
}

variable "vpc_id" {
  description = "VPC ID noi deploy MSK cluster (PHAI dien gia tri that truoc khi apply)"
  type        = string
  default     = "" # BAT BUOC dien gia tri that, khong de trong khi apply that
}

variable "vpc_cidr" {
  description = "CIDR block cua VPC, dung cho security group rule"
  type        = string
  default     = "10.0.0.0/16"
}

variable "subnet_ids" {
  description = "Danh sach subnet ID (nen trai deu qua >=2 Availability Zone)"
  type        = list(string)
  default     = [] # BAT BUOC dien gia tri that, khong de trong khi apply that
}
