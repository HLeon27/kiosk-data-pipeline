provider "aws" {
  region = "eu-west-2"
}


data "aws_vpc" "c27" {
  filter {
    name   = "tag:Name" # Filter by the Name tag of the VPC
    values = ["c27-VPC"]
  }
}

resource "aws_security_group" "rds_sg" {
  name        = "museum-sg" # Security group for museum RDS instance
  description = "Allow access to Postgres on 5432 for museum RDS instance."
  vpc_id      = data.aws_vpc.c27.id

  tags = {
    Name = "Security group for museum RDS instance (coursework)" # Tag for the security group
  }
}

resource "aws_vpc_security_group_ingress_rule" "ingress_rule_one" {
  security_group_id = aws_security_group.rds_sg.id
  cidr_ipv4         = "0.0.0.0/0"
  from_port         = 5432
  ip_protocol       = "tcp"
  to_port           = 5432
}

resource "aws_vpc_security_group_egress_rule" "egress_rule_one" {
  security_group_id = aws_security_group.rds_sg.id
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "-1" # Semantically equivalent to all ports
}

resource "aws_security_group" "ec2_sg" {
  name        = "ec2-sg" # Security group for EC2 instance
  description = "Allow access to EC2 instance."
  vpc_id      = data.aws_vpc.c27.id

  tags = {
    Name = "Security group for EC2 instance." # Tag for the security group
  }
}

resource "aws_vpc_security_group_ingress_rule" "ec2_sg_ingress" {
  security_group_id = aws_security_group.ec2_sg.id
  cidr_ipv4         = "0.0.0.0/0"
  from_port         = 22
  ip_protocol       = "tcp"
  to_port           = 22
}

resource "aws_vpc_security_group_egress_rule" "ec2_sg_egress" {
  security_group_id = aws_security_group.ec2_sg.id
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "-1" # Semantically equivalent to all ports
}

data "aws_ami" "amazon_linux" {
  most_recent = true
  owners      = ["amazon"]
  filter {
    name   = "name"
    values = ["al2023-ami-2023.*-x86_64"]
  }

  filter {
    name   = "virtualization-type"
    values = ["hvm"]
  }
}

resource "tls_private_key" "lmnh_key" {
  algorithm = "RSA"
  rsa_bits  = 4096
}

resource "aws_key_pair" "lmnh_key" {
  key_name   = "lmnh-key"
  public_key = tls_private_key.lmnh_key.public_key_openssh
}

resource "local_file" "lmnh_key" {
  content         = tls_private_key.lmnh_key.private_key_pem
  filename        = "${path.module}/lmnh-key.pem"
  file_permission = "0600" #read and write for owner only
}

resource "aws_instance" "lmnh_ec2" {
  ami                         = data.aws_ami.amazon_linux.id
  instance_type               = "t2.nano"
  subnet_id                   = "subnet-06801153cf4aba050"
  vpc_security_group_ids      = [aws_security_group.ec2_sg.id]
  associate_public_ip_address = true
  key_name                    = aws_key_pair.lmnh_key.key_name

  tags = {
    Name = "lmnh-ec2"
  }
}

resource "aws_db_instance" "museum-db" {
  allocated_storage            = 10
  db_name                      = "postgres"
  identifier                   = "museum-db"
  engine                       = "postgres"
  engine_version               = "17.11"
  instance_class               = "db.t3.micro"
  publicly_accessible          = true
  performance_insights_enabled = false
  skip_final_snapshot          = true
  db_subnet_group_name         = "subnet-group"
  vpc_security_group_ids       = [aws_security_group.rds_sg.id]
  username                     = var.DB_USERNAME
  password                     = var.DB_PASSWORD
}

